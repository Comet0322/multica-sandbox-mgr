FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /view-api .

FROM scratch
COPY --from=build /view-api /view-api
USER 65532:65532
ENV VIEW_ADDR=:8080
EXPOSE 8080
ENTRYPOINT ["/view-api"]
