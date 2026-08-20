FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -o /gateway .

FROM alpine:3.22
WORKDIR /app
COPY --from=build /gateway .
COPY index.html agent-policy.yaml ./
EXPOSE 8000
CMD ["./gateway"]
