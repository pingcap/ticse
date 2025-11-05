// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::path::PathBuf;

use bytes::Bytes;
use clap::{Parser, Subcommand};
use engine_traits::GetObjectOptions;
use kvengine::dfs::{DFSConfig, Dfs, S3Fs, Tagging};

// On AWS
// /cse-ctl dfs put ./upload.log prefix/data.log \
// --storage-class STANDARD \
// --tags "env=prod&delete=true"
//
// /cse-ctl dfs copy prefix/data.log prefix/data1.log \
// --storage-class STANDARD_IA \
// --tags "delete=true"
//
// /cse-ctl dfs get prefix/data1.log ./downloaded.log
//
// On Aliyun
// /cse-ctl dfs put ./upload.log prefix/data.log \
// --storage-class Standard \
// --tags "env=prod&delete=true"
//
// /cse-ctl dfs copy prefix/data.log prefix/data1.log \
// --storage-class IA \
// --tags "delete=true"
//
// /cse-ctl dfs get prefix/data1.log ./downloaded.log

#[derive(Parser)]
pub struct DfsCommand {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    #[clap(subcommand)]
    command: DfsSubcommand,
}
#[derive(Subcommand)]
enum DfsSubcommand {
    /// Upload local file to object storage
    Put {
        local_file: PathBuf,
        object_key: String,
        #[clap(long)]
        storage_class: Option<String>,
        #[clap(long)]
        tags: Option<String>, // e.g. "env=prod&delete=true"
    },
    /// Copy object within the same bucket
    Copy {
        src_key: String,
        dest_key: String,
        #[clap(long)]
        storage_class: Option<String>,
        #[clap(long)]
        tags: Option<String>,
    },
    /// Download object from bucket
    Get {
        object_key: String,
        local_file: PathBuf,
    },
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct DfsConfig {
    pub dfs: DFSConfig,
}

pub fn execute_dfs(cmd: DfsCommand) {
    let mut config = DfsConfig::default();
    if cmd.config.exists() {
        let data = std::fs::read(cmd.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }
    config.dfs.override_from_env();
    let s3fs = S3Fs::new_from_config(config.dfs);
    let s3fs_clone = s3fs.clone();
    let runtime = s3fs_clone.get_runtime();
    match &cmd.command {
        DfsSubcommand::Put {
            local_file,
            object_key,
            storage_class,
            tags,
        } => runtime
            .block_on(put_object(
                s3fs,
                object_key,
                local_file,
                storage_class.as_deref(),
                tags.as_deref(),
            ))
            .expect("failed to put file to dfs"),
        DfsSubcommand::Copy {
            src_key,
            dest_key,
            storage_class,
            tags,
        } => runtime
            .block_on(copy_object(
                s3fs,
                src_key,
                dest_key,
                storage_class.as_deref(),
                tags.as_deref(),
            ))
            .expect("failed to copy file in dfs"),
        DfsSubcommand::Get {
            object_key,
            local_file,
        } => runtime
            .block_on(get_object(s3fs, object_key, local_file))
            .expect("failed to get file from dfs"),
    }
}

pub async fn put_object(
    s3fs: S3Fs,
    key: &str,
    local_file: &PathBuf,
    storage_class: Option<&str>,
    tags: Option<&str>,
) -> kvengine::dfs::Result<()> {
    let data = std::fs::read(local_file.as_path()).map_err(|err| {
        kvengine::dfs::Error::Io(format!(
            "failed to read local file to {:?}: {:?}",
            local_file, err
        ))
    })?;
    let object_bytes = Bytes::from(data);
    let tagging = tags.map(|query| Tagging::from_url_encoded(query));
    s3fs.put_object_with_options(
        key.to_string(),
        object_bytes,
        key.to_string(),
        tagging.as_ref(),
        storage_class,
        None,
    )
    .await?;
    println!(
        "Uploaded '{}' → '{}' with tags {:?} and storage class {:?}",
        local_file.display(),
        key,
        tags,
        storage_class
    );
    Ok(())
}

pub async fn copy_object(
    s3fs: S3Fs,
    src_key: &str,
    dest_key: &str,
    storage_class: Option<&str>,
    tags: Option<&str>,
) -> kvengine::dfs::Result<()> {
    let tagging = tags.map(|query| Tagging::from_url_encoded(query));
    s3fs.copy_object(src_key, dest_key, tagging.as_ref(), storage_class)
        .await?;
    println!(
        "Copied '{}' → '{}' with tags {:?} and storage class {:?}",
        src_key, dest_key, tags, storage_class
    );
    Ok(())
}

pub async fn get_object(s3fs: S3Fs, key: &str, local_file: &PathBuf) -> kvengine::dfs::Result<()> {
    let object_bytes = s3fs
        .get_object(
            key.to_string(),
            key.to_string(),
            GetObjectOptions::default(),
        )
        .await?;
    std::fs::write(local_file.as_path(), &object_bytes).map_err(|err| {
        kvengine::dfs::Error::Io(format!(
            "failed to write local file to {:?}: {:?}",
            local_file, err
        ))
    })?;
    println!("Downloaded '{}' → '{}'", key, local_file.display());
    Ok(())
}
