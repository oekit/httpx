package codec

import (
	"errors"
	"net/url"
	"reflect"
	"strconv"
	"strings"

	pkgerrors "github.com/oekit/pkg/errors"
)

// FormCodec 是 application/x-www-form-urlencoded 编解码器（#7）。
//
// 边界（明示）：仅支持**扁平**结构体字段（string/数值/bool/slice-of-scalar），
// 键名取 `form:"..."` tag（缺省用字段名；`form:",omitempty"` 这类空名 tag
// 同样回退字段名，#111）；嵌套结构与 map 不支持——
// form 语义本身是平铺 kv，需要嵌套请改用 json codec。
// slice 编码为重复键（k=v1&k=v2）；解码接受重复键与逗号分隔
// （k=a,b,c → [a b c]，#110）。元素值按原样保真：#433 起仅「单值逗号分隔」
// 的人写形态对切分后的段做 TrimSpace，重复键/单值形态逐元素原样解码（与
// 标量字段一致，Marshal→Unmarshal 往返不静默剥除首尾空白）。
//
// 逗号切分口径（#451）：切分决策在 URL 解码**之前**、按原始 query 文本做——
// 仅当该键在原始 query 中恰有一个参数对且原始值含**字面** ',' 时才切分
// （切分后的段各自 URL 解码 + TrimSpace）；'%2C' 编码的逗号只作数据、不触发
// 切分，多值（重复键）形态一律不切分（Marshal 产出即逐键一个值）。因此
// 「元素本身含逗号的 slice」Marshal→Unmarshal 自家往返无损（Encode 把元素内
// 逗号转义为 %2C，解码端按数据还原）。
type FormCodec struct{}

func (FormCodec) Name() string        { return "form" }
func (FormCodec) ContentType() string { return "application/x-www-form-urlencoded" }

func (FormCodec) Marshal(v any) ([]byte, error) {
	vals, err := encodeForm(v)
	if err != nil {
		return nil, err
	}
	return []byte(vals.Encode()), nil
}

func (FormCodec) Unmarshal(data []byte, v any) error {
	vals, err := url.ParseQuery(string(data))
	if err != nil {
		return pkgerrors.Wrapf(err, "form: parse query")
	}
	return decodeForm(vals, parseCommaFormSlices(string(data)), v)
}

func init() {
	RegisterCodec(FormCodec{})
}

var errUnsupportedFormKind = errors.New("form: unsupported field type (flat scalars/slices only)")

func encodeForm(v any) (url.Values, error) {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, errors.New("form: cannot marshal nil pointer")
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		// 非 struct：退回单值编码（string/数值）
		vals := url.Values{}
		s, err := scalarToString(rv)
		if err != nil {
			return nil, err
		}
		vals.Set("value", s)
		return vals, nil
	}
	vals := url.Values{}
	rt := rv.Type()
	for i := range rt.NumField() {
		f := rt.Field(i)
		if !f.IsExported() {
			continue
		}
		key, skip := formTagKey(f)
		if skip {
			continue
		}
		fv := rv.Field(i)
		if fv.Kind() == reflect.Slice {
			for j := range fv.Len() {
				s, err := scalarToString(fv.Index(j))
				if err != nil {
					return nil, pkgerrors.Wrapf(err, "form: field %s", f.Name)
				}
				vals.Add(key, s)
			}
			continue
		}
		s, err := scalarToString(fv)
		if err != nil {
			return nil, pkgerrors.Wrapf(err, "form: field %s", f.Name)
		}
		vals.Set(key, s)
	}
	return vals, nil
}

// parseCommaFormSlices 从原始 query 文本识别「人写单值逗号分隔」形态的键
// （#451）：键在原始 query 中恰出现一个参数对且原始值（解码前）含字面 ','
// 才命中；返回 key → 按字面 ',' 切分、逐段 URL 解码并 TrimSpace 后的元素。
// '%2C' 编码的逗号不触发切分（作为数据保真）；重复键（多值）形态一律不切分。
// 仅在 url.ParseQuery 已成功之后调用（转义非法形态已在上游报错）。
func parseCommaFormSlices(rawQuery string) map[string][]string {
	if !strings.Contains(rawQuery, ",") {
		return nil
	}
	type pairInfo struct {
		count int
		raw   string
	}
	infos := make(map[string]*pairInfo)
	for _, pair := range strings.Split(rawQuery, "&") {
		if pair == "" {
			continue
		}
		rawKey, rawVal, hasValue := strings.Cut(pair, "=")
		key, err := url.QueryUnescape(rawKey)
		if err != nil {
			continue
		}
		info := infos[key]
		if info == nil {
			info = &pairInfo{}
			infos[key] = info
		}
		info.count++
		if hasValue {
			info.raw = rawVal
		} else {
			info.raw = ""
		}
	}
	var out map[string][]string
	for key, info := range infos {
		if info.count != 1 || !strings.Contains(info.raw, ",") {
			continue
		}
		rawParts := strings.Split(info.raw, ",")
		parts := make([]string, 0, len(rawParts))
		valid := true
		for _, rp := range rawParts {
			dec, err := url.QueryUnescape(rp)
			if err != nil {
				valid = false
				break
			}
			parts = append(parts, strings.TrimSpace(dec))
		}
		if !valid {
			continue
		}
		if out == nil {
			out = make(map[string][]string)
		}
		out[key] = parts
	}
	return out
}

func decodeForm(vals url.Values, commaSlices map[string][]string, v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return errors.New("form: Unmarshal target must be non-nil pointer")
	}
	rv = rv.Elem()
	if rv.Kind() != reflect.Struct {
		return decodeScalarForm(vals, rv)
	}
	rt := rv.Type()
	for i := range rt.NumField() {
		f := rt.Field(i)
		if !f.IsExported() {
			continue
		}
		key, skip := formTagKey(f)
		if skip {
			continue
		}
		raws, ok := vals[key]
		if !ok || len(raws) == 0 {
			continue // 缺键保持零值
		}
		fv := rv.Field(i)
		if fv.Kind() == reflect.Slice {
			elems := raws
			if parts, ok := commaSlices[key]; ok {
				elems = parts // 人写单值逗号形态（解码前判定，#451）
			}
			if err := setSlice(fv, elems); err != nil {
				return pkgerrors.Wrapf(err, "form: field %s", f.Name)
			}
			continue
		}
		if err := setScalar(fv, raws[0]); err != nil {
			return pkgerrors.Wrapf(err, "form: field %s", f.Name)
		}
	}
	return nil
}

// formTagKey 解析 `form:"..."` tag：返回键名与是否跳过该字段。首段 "-" 跳过；
// 首段为空（Go 标准库风格 `form:",omitempty"`，#111）回退字段名——修复前空
// 首段把键名置成空串：编码出 "=v" 无名参数、解码侧用空键查值恒零值。
func formTagKey(f reflect.StructField) (key string, skip bool) {
	key = f.Name
	if tag := f.Tag.Get("form"); tag != "" {
		parts := strings.Split(tag, ",")
		if parts[0] == "-" {
			return "", true
		}
		if parts[0] != "" {
			key = parts[0]
		}
	}
	return key, false
}

// setSlice 按已确定的元素列表逐元素解码进 slice：逗号切分与 TrimSpace 的
// 决策已在 Unmarshal 入口按原始 query 文本完成（parseCommaFormSlices，
// #451），此处不再对元素做任何按逗号的二次切分或修剪——重复键/单值形态
// 逐元素原样（#433 往返保真）。
func setSlice(fv reflect.Value, elems []string) error {
	slice := reflect.MakeSlice(fv.Type(), len(elems), len(elems))
	for i, raw := range elems {
		if err := setScalar(slice.Index(i), raw); err != nil {
			return err
		}
	}
	fv.Set(slice)
	return nil
}

func setScalar(fv reflect.Value, raw string) error {
	switch fv.Kind() {
	case reflect.String:
		fv.SetString(raw)
	case reflect.Bool:
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return pkgerrors.Wrapf(err, "parse bool %q", raw)
		}
		fv.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		// 按目标字段位宽解析（#109）：64 位解析后 SetInt 对越界值**静默截断**
		// （300 写进 int8 变 44），必须按位宽报错——与 encoding/json 的
		// 「cannot unmarshal 300 into int8」语义对齐
		n, err := strconv.ParseInt(raw, 10, fv.Type().Bits())
		if err != nil {
			return pkgerrors.Wrapf(err, "parse int %q", raw)
		}
		fv.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(raw, 10, fv.Type().Bits())
		if err != nil {
			return pkgerrors.Wrapf(err, "parse uint %q", raw)
		}
		fv.SetUint(n)
	case reflect.Float32, reflect.Float64:
		// 按目标字段位宽解析：64 位解析后 SetFloat 对 float32 越界值静默
		// 变 ±Inf（1e40 写进 float32 得 +Inf、err 为 nil），与整数分支
		// #109 的「按位宽报错」口径及 encoding/json 越界报错语义对齐
		f, err := strconv.ParseFloat(raw, fv.Type().Bits())
		if err != nil {
			return pkgerrors.Wrapf(err, "parse float %q", raw)
		}
		fv.SetFloat(f)
	default:
		return errUnsupportedFormKind
	}
	return nil
}

func scalarToString(rv reflect.Value) (string, error) {
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return "", nil
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.String:
		return rv.String(), nil
	case reflect.Bool:
		return strconv.FormatBool(rv.Bool()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(rv.Uint(), 10), nil
	case reflect.Float32:
		return strconv.FormatFloat(rv.Float(), 'f', -1, 32), nil
	case reflect.Float64:
		return strconv.FormatFloat(rv.Float(), 'f', -1, 64), nil
	default:
		return "", errUnsupportedFormKind
	}
}

func decodeScalarForm(vals url.Values, rv reflect.Value) error {
	raws, ok := vals["value"]
	if !ok || len(raws) == 0 {
		return nil
	}
	return setScalar(rv, raws[0])
}
