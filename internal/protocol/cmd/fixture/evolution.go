package main

import (
	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"google.golang.org/protobuf/encoding/protowire"
)

func futureAssignment() *pb.Assignment {
	assignment := golden()
	// Add unknown fields at both levels so ignoring a future outer field cannot
	// hide corruption of the nested fencing identity or existing 64-bit values.
	assignment.ProtoReflect().SetUnknown(futureFields())
	assignment.Authority.ProtoReflect().SetUnknown(futureFields())
	return assignment
}

func futureFields() []byte {
	// Exercise each ordinary wire type. These field numbers belong only to this
	// fixture; no production field is added or renumbered to prove compatibility.
	fields := protowire.AppendTag(nil, 100, protowire.VarintType)
	fields = protowire.AppendVarint(fields, 9007199254740993)
	fields = protowire.AppendTag(fields, 101, protowire.BytesType)
	fields = protowire.AppendBytes(fields, []byte("future λ field"))
	fields = protowire.AppendTag(fields, 102, protowire.Fixed32Type)
	fields = protowire.AppendFixed32(fields, 0xfedcba98)
	fields = protowire.AppendTag(fields, 103, protowire.Fixed64Type)
	return protowire.AppendFixed64(fields, 0xfedcba9876543210)
}
