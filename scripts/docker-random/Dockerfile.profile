FROM amazonlinux:2023.12.20260831.0

RUN dnf update -y && dnf install -y \
    binutils \
    jemalloc-devel \
    graphviz \
    ghostscript
