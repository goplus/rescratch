package export

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

const maxMetadataDepth = 64

// validateMetadata 检查解码后的键，避免 Unicode 转义绕过敏感字段检查。
// 只验证归档字节，不重新序列化；写入侧仍必须先脱敏。
func validateMetadata(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	start, err := decoder.Token()
	if err != nil || start != json.Delim('{') {
		return errors.New("metadata must be a JSON object")
	}
	if err := metadataContainer(decoder, json.Delim('{'), 1); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("metadata must contain one JSON object")
	}
	return nil
}

func metadataContainer(decoder *json.Decoder, kind json.Delim, depth int) error {
	if depth > maxMetadataDepth {
		return errors.New("metadata nesting exceeds depth limit")
	}
	for decoder.More() {
		if kind == '{' {
			key, err := decoder.Token()
			if err != nil {
				return errors.New("invalid metadata JSON")
			}
			if key == "project_token" {
				return errors.New("metadata contains project_token")
			}
		}
		value, err := decoder.Token()
		if err != nil {
			return errors.New("invalid metadata JSON")
		}
		if delimiter, ok := value.(json.Delim); ok {
			if err := metadataContainer(decoder, delimiter, depth+1); err != nil {
				return err
			}
		}
	}
	end, err := decoder.Token()
	want := json.Delim('}')
	if kind == '[' {
		want = ']'
	}
	if err != nil || end != want {
		return errors.New("invalid metadata JSON")
	}
	return nil
}
