package temporalpayload

import (
	"context"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

const (
	inlineEncoding = "binary/mao-encrypted-v1"
	blobEncoding   = "binary/mao-artifact-v1"
	inlineLimit    = 128 << 10
)

type payloadCodec struct{ archive *Archive }

var _ converter.PayloadCodec = (*payloadCodec)(nil)

// New creates the service/worker converter. Every payload is encrypted, and
// payloads larger than 128 KiB are stored as immutable encrypted artifacts.
// Codec failures block replay rather than terminally failing a task.
func New(key []byte, artifactRoot string) (converter.DataConverter, error) {
	archive, err := NewArchive(key, artifactRoot)
	if err != nil {
		return nil, err
	}
	return converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), &payloadCodec{archive: archive}), nil
}

func (c *payloadCodec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	result := make([]*commonpb.Payload, len(payloads))
	for i, payload := range payloads {
		if payload == nil || proto.Size(payload) > maxArtifactBytes {
			return nil, converter.NewWorkflowTaskFailureError(ErrInvalid)
		}
		plain, err := (proto.MarshalOptions{Deterministic: true}).Marshal(payload)
		if err != nil {
			return nil, converter.NewWorkflowTaskFailureError(ErrInvalid)
		}
		var sealed []byte
		encoding := inlineEncoding
		if len(plain)+c.archive.aead.Overhead() > inlineLimit {
			id, err := c.archive.putPayload(context.Background(), plain)
			clear(plain)
			if err != nil {
				return nil, converter.NewWorkflowTaskFailureError(err)
			}
			sealed, encoding = []byte(id), blobEncoding
		} else {
			sealed = c.archive.aead.Seal(nil, nil, plain, []byte(inlineEncoding))
			clear(plain)
		}
		result[i] = &commonpb.Payload{
			Metadata: map[string][]byte{converter.MetadataEncoding: []byte(encoding)},
			Data:     sealed,
		}
	}
	return result, nil
}

func (c *payloadCodec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	result := make([]*commonpb.Payload, len(payloads))
	for i, payload := range payloads {
		if payload == nil || len(payload.Metadata) != 1 {
			return nil, converter.NewWorkflowTaskFailureError(ErrInvalid)
		}
		sealed := payload.Data
		switch string(payload.Metadata[converter.MetadataEncoding]) {
		case inlineEncoding:
			if len(sealed) > inlineLimit {
				return nil, converter.NewWorkflowTaskFailureError(ErrInvalid)
			}
		case blobEncoding:
			var err error
			sealed, err = c.archive.getCiphertext(context.Background(), string(sealed))
			if err != nil {
				return nil, converter.NewWorkflowTaskFailureError(err)
			}
		default:
			return nil, converter.NewWorkflowTaskFailureError(ErrInvalid)
		}
		plain, err := c.archive.aead.Open(nil, nil, sealed, []byte(inlineEncoding))
		if err != nil {
			return nil, converter.NewWorkflowTaskFailureError(ErrInvalid)
		}
		result[i] = &commonpb.Payload{}
		err = proto.Unmarshal(plain, result[i])
		clear(plain)
		if err != nil {
			return nil, converter.NewWorkflowTaskFailureError(ErrInvalid)
		}
	}
	return result, nil
}
