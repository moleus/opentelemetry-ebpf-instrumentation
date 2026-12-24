FROM golang:1.25 AS build
ARG LDFLAGS=""
WORKDIR /src
COPY main.go .
RUN go mod init load \
  && go get github.com/IBM/sarama@v1.45.2 github.com/segmentio/kafka-go@v0.4.48 github.com/twmb/franz-go@v1.20.5 \
  && go mod tidy && CGO_ENABLED=0 go build -ldflags "$LDFLAGS" -o /load .
FROM python:3.13-slim
RUN pip install --no-cache-dir confluent-kafka==2.12.2
COPY --from=build /load /load
COPY app.py /app.py
