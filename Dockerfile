FROM golang:1.24-alpine AS builder

WORKDIR /app

# Copy go mod and sum files first
COPY go.mod go.sum ./

# Install git and ca-certificates in one layer
RUN apk update && apk add --no-cache git ca-certificates

ARG GH_PAT

# Configure git for private repositories
RUN git config --global url."https://${GH_PAT}:@github.com/".insteadOf "https://github.com/"

# Set GOPRIVATE to ensure Go doesn't try to use proxy for private repos
ENV GOPRIVATE=github.com/hivemindd/*
ENV GOPROXY=direct

# Download dependencies only (cached if go.mod/go.sum unchanged)
RUN go mod download

# Now copy the rest of the source code
COPY . .

# Build with optimizations
ENV CGO_ENABLED=0
ENV GOOS=linux
RUN go build -ldflags="-w -s" -o app .

# Use distroless for smaller, more secure image
FROM gcr.io/distroless/static-debian11:nonroot

COPY --from=builder /app/app /app
EXPOSE 9011

USER 65532:65532

CMD ["/app"] 


