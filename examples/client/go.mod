module github.com/mashiike/go-otlp-helper/examples/client

go 1.26.0

replace github.com/mashiike/go-otlp-helper => ../../

require (
	github.com/mashiike/go-otlp-helper v0.0.0-00010101000000-000000000000
	go.opentelemetry.io/proto/otlp v1.11.0
)

require (
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/grpc v1.85.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)
