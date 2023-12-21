use hyper::{Client, Uri};
use hyper::body::HttpBody as _;

#[tokio::main]
async fn main1() {
    println!("asdf");
    let client = Client::new();
    let url = "http://127.0.0.1:29000/load_data?cluster_id=7314969252192705039".parse::<Uri>().unwrap();
    let mut response = client.get(url).await.unwrap();
    if response.status().is_success() {
        // 处理响应体
        while let Some(chunk) = response.body_mut().data().await {
            let chunk = chunk.unwrap();
            // 这里可以将响应体按照需求进行处理
            println!("asdfadf{}", std::str::from_utf8(&chunk).unwrap());
        }
    } else {
        // 处理错误
        println!("请求返回错误：{:?}", response.status());
    }
}

#[tokio::main]
async fn main(){
    let client = Client::new();
    let uri = Uri::builder()
        .scheme("http")
        .authority("127.0.0.1:29000")
        .path_and_query("/load_data?cluster_id=7314969252192705039")
        .build().unwrap();

    println!("url:{}",uri.to_string());
    let mut response = client.get(uri).await.unwrap();
    if response.status().is_success() {
        // 处理响应体
        while let Some(chunk) = response.body_mut().data().await {
            let chunk = chunk.unwrap();
            // 这里可以将响应体按照需求进行处理
            println!("asdfadf{}", std::str::from_utf8(&chunk).unwrap());
        }
    } else {
        // 处理错误
        println!("请求返回错误：{:?}", response.status());
    }
}