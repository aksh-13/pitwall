# One image holding every Go program in this project.
# docker-compose picks which one to run with `command:`.

# Stage 1: compile.
FROM golang:1.27-alpine AS build
WORKDIR /src
# Copy the dependency list first so Docker can reuse downloaded modules when
# only the code changes.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# CGO_ENABLED=0 makes self-contained binaries that need nothing from the OS.
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/...

# Stage 2: a small image with just the binaries.
FROM alpine:3.22
COPY --from=build /out/ /usr/local/bin/
