# Build the Go Binary.
FROM golang:1.19 as build_trace-api
ENV CGO_ENABLED 0
ARG BUILD_REF

# Copy the source code into the container.
COPY . /trace-service

# Build the service binary.
WORKDIR /trace-service/app/trace-api
RUN go build -ldflags "-X main.build=${BUILD_REF}"

# Run the Go Binary in Alpine.
FROM alpine:3.16
ARG BUILD_DATE
ARG BUILD_REF

COPY --from=build_trace-api /trace-service/app/trace-api/trace-api /app/trace-api
WORKDIR /app
CMD ["./trace-api"]

LABEL org.opencontainers.image.created="${BUILD_DATE}" \
      org.opencontainers.image.title="trace-api" \
      org.opencontainers.image.authors="Mayil Vahana Sarvanandham<mayil.ait@gmail.com>" \
      org.opencontainers.image.revision="${BUILD_REF}" \
      org.opencontainers.image.vendor="Intuit Craft"