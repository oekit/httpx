package codec

import (
	"strings"
	"testing"
)

// TestFormCodec_Float32OverflowErrors 回归：浮点按目标字段位宽解析，越界报错
// ——修复前按 64 位解析后 SetFloat 对 float32 字段静默变成 +Inf（err 为 nil），
// 与 #109 整数分支按位宽报错的口径及 encoding/json 的「cannot unmarshal 1e40
// into float32」越界语义不一致。
func TestFormCodec_Float32OverflowErrors(t *testing.T) {
	c := GetCodec("form")

	var f32 struct {
		Ratio float32 `form:"ratio"`
	}
	err := c.Unmarshal([]byte("ratio=1e40"), &f32)
	if err == nil {
		t.Fatalf("1e40 into float32 must error, got silent overflow to %v", f32.Ratio)
	}
	if !strings.Contains(err.Error(), "out of range") {
		t.Fatalf("err = %v, want out-of-range", err)
	}
	if f32.Ratio != 0 {
		t.Fatalf("field written despite error: %v", f32.Ratio)
	}

	// float64 越界既有报错口径不回归
	var f64 struct {
		Value float64 `form:"value"`
	}
	if err := c.Unmarshal([]byte("value=1e400"), &f64); err == nil {
		t.Fatalf("1e400 into float64 must error, got %v", f64.Value)
	}

	// 范围内正常值（含 float32 可表示小数）不受影响
	type ok struct {
		Ratio float32 `form:"ratio"`
		Score float64 `form:"score"`
	}
	var out ok
	if err := c.Unmarshal([]byte("ratio=1.5&score=2.25"), &out); err != nil {
		t.Fatalf("in-range values must decode: %v", err)
	}
	if out.Ratio != 1.5 || out.Score != 2.25 {
		t.Fatalf("in-range decode mismatch: %+v", out)
	}
}
