# Release image, built by GoReleaser: it only COPYs the binary it has already cross-compiled (no compile in Docker).
# glibc base (the binary links glibc), no shell, runs as the nonroot user of the base image.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
ARG TARGETPLATFORM
COPY $TARGETPLATFORM/semaffore /usr/local/bin/semaffore
COPY LICENSE NOTICE release/THIRD_PARTY_LICENSES.txt /licenses/
EXPOSE 1031
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/semaffore"]
