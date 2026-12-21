FROM golang:1.27 AS build
WORKDIR /app
COPY go.mod main.go ./
RUN go mod tidy && CGO_ENABLED=0 go build -o service .

FROM alpine:3.19
COPY --from=build /app/service /service
EXPOSE 8080
CMD ["/service"]