# Build persistd natively with the Materialize toolchain, then copy only the
# resulting executable into the image build context.
FROM debian:trixie-slim
COPY --chmod=0555 persistd /usr/local/bin/persistd
USER 65532:65532
EXPOSE 19747
ENTRYPOINT ["/usr/local/bin/persistd"]
