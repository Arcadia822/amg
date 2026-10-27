// The channel Apps are their own module so a third-party IM SDK never enters the
// gateway's dependency graph: the gateway only speaks the stdio plugin protocol to
// them. The replace keeps the shared model and SDK on the checkout this tree lives in.
module github.com/arcadia/amg/examples/plugins/channels

go 1.27.0

require (
	github.com/arcadia/amg v0.0.0
	github.com/larksuite/oapi-sdk-go/v3 v3.12.2
)

require (
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/gorilla/websocket v1.5.0 // indirect
)

replace github.com/arcadia/amg => ../../..
