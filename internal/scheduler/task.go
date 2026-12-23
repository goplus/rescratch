package scheduler

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	api "github.com/goplus/rescratch/api/scheduler"
)

var (
	ErrInputConflict   = errors.New("work key already registered with different input")
	ErrInvalidTaskTime = errors.New("invalid task time")
	ErrNegativeValue   = errors.New("negative expected value")
	ErrUnknownTaskType = errors.New("unknown task type")
	ErrUnknownGroup    = errors.New("unknown scheduling group")
)

func validateTimes(s api.TaskSpec) error {
	switch {
	case s.EligibleAt.IsZero():
		return fmt.Errorf("%w: eligible_at", ErrInvalidTaskTime)
	case s.DueAt != nil && s.DueAt.IsZero():
		return fmt.Errorf("%w: due_at", ErrInvalidTaskTime)
	case s.ExpiresAt != nil && (s.ExpiresAt.IsZero() || !s.ExpiresAt.After(s.EligibleAt)):
		return fmt.Errorf("%w: expires_at", ErrInvalidTaskTime)
	}
	return nil
}

// PrepareTask 在校验和计算摘要前将时间统一到 PostgreSQL 可往返的 UTC 微秒精度。
// 保留首次提交的估值提示，重投时只比较不可变输入。
func PrepareTask(s api.TaskSpec) (Task, error) {
	s.EligibleAt = s.EligibleAt.UTC().Truncate(time.Microsecond)
	s.DueAt = utcMicros(s.DueAt)
	s.ExpiresAt = utcMicros(s.ExpiresAt)
	digest, err := inputDigest(s)
	if err != nil {
		return Task{}, err
	}
	return Task{
		Spec:        s,
		InputDigest: digest,
		Status:      api.TaskQueued,
	}, nil
}

// JSON 对象按键排序，数组保序。保留数值字面量，避免大整数转 float64 丢失精度。
func inputDigest(s api.TaskSpec) (string, error) {
	for _, id := range []string{s.Submitter, s.WorkKey, s.TaskType, s.Group} {
		if strings.TrimSpace(id) == "" {
			return "", errors.New("missing task identity")
		}
	}
	if s.DedupeKey != nil && strings.TrimSpace(*s.DedupeKey) == "" {
		return "", errors.New("empty dedupe key")
	}
	if s.ExpectedValue < 0 {
		return "", ErrNegativeValue
	}
	if s.EstimatedDurationMS != nil && *s.EstimatedDurationMS <= 0 {
		return "", errors.New("invalid task estimate")
	}
	if err := s.EstimatedUsage.Validate(); err != nil {
		return "", err
	}
	if err := validateTimes(s); err != nil {
		return "", err
	}
	if !utf8.Valid(s.Payload) || !json.Valid(s.Payload) || !validEscapes(s.Payload) {
		return "", errors.New("invalid task payload")
	}
	dec := json.NewDecoder(bytes.NewReader(s.Payload))
	dec.UseNumber()
	payload, err := readValue(dec)
	if err != nil {
		return "", err
	}
	if payload == nil {
		return "", errors.New("invalid task payload")
	}
	data, err := json.Marshal(struct {
		Type       string
		Group      string
		DedupeKey  *string
		Payload    any
		EligibleAt time.Time
		DueAt      *time.Time
		ExpiresAt  *time.Time
	}{
		Type:       s.TaskType,
		Group:      s.Group,
		DedupeKey:  s.DedupeKey,
		Payload:    payload,
		EligibleAt: s.EligibleAt,
		DueAt:      s.DueAt,
		ExpiresAt:  s.ExpiresAt,
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func utcMicros(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC().Truncate(time.Microsecond)
	return &u
}

// validEscapes 在 json.Valid 之后检查转义。Go 会将孤立的代理项替换为 U+FFFD，
// 会使不同输入得到相同的摘要。跳过转义的反斜线，允许字面文本 "\\u0000"。
func validEscapes(raw []byte) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		v, _ := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		i += 4
		switch {
		case v == 0 || v >= 0xdc00 && v <= 0xdfff:
			return false
		case v >= 0xd800 && v <= 0xdbff:
			if !bytes.HasPrefix(raw[i+1:], []byte(`\u`)) {
				return false
			}
			low, _ := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}

// 逐层读取已经通过语法检查的 JSON。对象按解码后的键名检查重复键。
func readValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch tok {
	case json.Delim('{'):
		obj := make(map[string]any)
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return nil, err
			}
			name := key.(string)
			if _, ok := obj[name]; ok {
				return nil, errors.New("duplicate task payload key")
			}
			obj[name], err = readValue(dec)
			if err != nil {
				return nil, err
			}
		}
		_, err = dec.Token()
		return obj, err
	case json.Delim('['):
		items := make([]any, 0)
		for dec.More() {
			v, err := readValue(dec)
			if err != nil {
				return nil, err
			}
			items = append(items, v)
		}
		_, err = dec.Token()
		return items, err
	default:
		return tok, nil
	}
}
