PROTO_DIR := api/proto
PB_DIR := api/pb
PROTO_FILES := $(wildcard $(PROTO_DIR)/*.proto)

.PHONY: proto proto-tools clean

proto-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

proto: $(PROTO_FILES)
	mkdir -p $(PB_DIR)
	protoc \
		--proto_path=$(PROTO_DIR) \
		--go_out=$(PB_DIR) --go_opt=paths=source_relative \
		--go-grpc_out=$(PB_DIR) --go-grpc_opt=paths=source_relative \
		$(notdir $(PROTO_FILES))

clean:
	rm -f $(PB_DIR)/*.pb.go
