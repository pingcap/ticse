FROM ubuntu:20.04

ARG DEBIAN_FRONTEND=noninteractive
ENV TZ=Asia/Shanghai
RUN apt-get update -y && apt-get install -y \
    binutils \
    libjemalloc-dev \
    graphviz \
    ghostscript
