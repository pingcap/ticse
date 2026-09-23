# https://github.com/PingCAP-QE/artifacts/blob/main/dockerfiles/products/tikv/nextgen.Dockerfile
# Based on Rocky Linux 9
ARG BASE_IMG=ghcr.io/pingcap-qe/bases/tikv-base:v1.12.3

FROM $BASE_IMG

RUN sed -e 's|^mirrorlist=|#mirrorlist=|g' \
        -e 's|^#baseurl=http://dl.rockylinux.org/$contentdir|baseurl=https://mirrors.aliyun.com/rockylinux|g' \
        -i.bak \
        /etc/yum.repos.d/rocky*.repo && \
    dnf clean all && dnf makecache && \
    dnf update -y && dnf install -y \
    binutils \
    epel-release \
    jemalloc-devel \
    graphviz \
    ghostscript
