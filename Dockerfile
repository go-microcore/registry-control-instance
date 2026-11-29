FROM gcr.io/distroless/static:nonroot
ARG TARGETARCH
WORKDIR /
COPY --chmod=755 bin/registry-control-instance_linux_${TARGETARCH} /registry-control-instance
ENTRYPOINT ["/registry-control-instance"]
CMD ["help"]
