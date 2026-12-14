package protocol

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/common"
)

// MySQLResultSetEncoder MySQL ResultSet 协议编码器
// 专门用于编码查询结果集（ResultSet）相关的协议包
// 严格按照 MySQL 5.7/8.0 协议规范实现
type MySQLResultSetEncoder struct{}

// NewMySQLResultSetEncoder 创建 ResultSet 编码器
func NewMySQLResultSetEncoder() *MySQLResultSetEncoder {
	return &MySQLResultSetEncoder{}
}

// ============================================================================
// Length-Encoded Integer (lenenc-int)
// ============================================================================
// 根据 MySQL 协议规范：
// - 如果值 < 251，使用 1 字节
// - 如果值 >= 251 且 < 2^16，使用 0xFC + 2 字节
// - 如果值 >= 2^16 且 < 2^24，使用 0xFD + 3 字节
// - 如果值 >= 2^24，使用 0xFE + 8 字节

// WriteLenEncInt 编码 Length-Encoded Integer
func (e *MySQLResultSetEncoder) WriteLenEncInt(value uint64) []byte {
	if value < 251 {
		return []byte{byte(value)}
	} else if value < (1 << 16) {
		return []byte{0xFC, byte(value), byte(value >> 8)}
	} else if value < (1 << 24) {
		return []byte{0xFD, byte(value), byte(value >> 8), byte(value >> 16)}
	} else {
		return []byte{
			0xFE,
			byte(value), byte(value >> 8), byte(value >> 16), byte(value >> 24),
			byte(value >> 32), byte(value >> 40), byte(value >> 48), byte(value >> 56),
		}
	}
}

// ============================================================================
// Length-Encoded String (lenenc-str)
// ============================================================================
// 格式：lenenc-int(length) + string bytes

// WriteLenEncString 编码 Length-Encoded String
func (e *MySQLResultSetEncoder) WriteLenEncString(str string) []byte {
	if str == "" {
		return []byte{0x00} // 空字符串编码为 0x00
	}

	strBytes := []byte(str)
	length := uint64(len(strBytes))

	// 先写入长度
	result := e.WriteLenEncInt(length)
	// 再写入字符串内容
	result = append(result, strBytes...)

	return result
}

// WriteLenEncNullString 编码可能为 NULL 的字符串
// NULL 值编码为 0xFB
func (e *MySQLResultSetEncoder) WriteLenEncNullString(str *string) []byte {
	if str == nil {
		return []byte{0xFB} // NULL marker
	}
	return e.WriteLenEncString(*str)
}

// ============================================================================
// Column Definition Packet (41 bytes protocol)
// ============================================================================
// 严格按照 MySQL 协议规范：
// https://dev.mysql.com/doc/internals/en/com-query-response.html#packet-Protocol::ColumnDefinition41

// ColumnDefinition 列定义结构
//type ColumnDefinition struct {
//	Catalog      string // 总是 "def"
//	Schema       string // 数据库名（可为空）
//	Table        string // 表名（可为空）
//	OrgTable     string // 原始表名（可为空）
//	Name         string // 列名（必填）
//	OrgName      string // 原始列名（通常与 Name 相同）
//	CharacterSet uint16 // 字符集，通常 0x21(utf8) 或 0x3F(binary)
//	ColumnLength uint32 // 列长度
//	ColumnType   byte   // MySQL 字段类型（见 MySQLFieldType）
//	Flags        uint16 // 列标志（见 ColumnFlags）
//	Decimals     byte   // 小数位数（数值类型使用）
//}

// MySQLFieldType preserves the public byte aliases. New consumers use common.COLUMN_TYPE_*.
const (
	MYSQL_TYPE_DECIMAL     byte = common.COLUMN_TYPE_DECIMAL
	MYSQL_TYPE_TINY        byte = common.COLUMN_TYPE_TINY   // TINYINT
	MYSQL_TYPE_SHORT       byte = common.COLUMN_TYPE_SHORT  // SMALLINT
	MYSQL_TYPE_LONG        byte = common.COLUMN_TYPE_LONG   // INT
	MYSQL_TYPE_FLOAT       byte = common.COLUMN_TYPE_FLOAT  // FLOAT
	MYSQL_TYPE_DOUBLE      byte = common.COLUMN_TYPE_DOUBLE // DOUBLE
	MYSQL_TYPE_NULL        byte = common.COLUMN_TYPE_NULL
	MYSQL_TYPE_TIMESTAMP   byte = common.COLUMN_TYPE_TIMESTAMP
	MYSQL_TYPE_LONGLONG    byte = common.COLUMN_TYPE_LONGLONG // BIGINT
	MYSQL_TYPE_INT24       byte = common.COLUMN_TYPE_INT24    // MEDIUMINT
	MYSQL_TYPE_DATE        byte = common.COLUMN_TYPE_DATE
	MYSQL_TYPE_TIME        byte = common.COLUMN_TYPE_TIME
	MYSQL_TYPE_DATETIME    byte = common.COLUMN_TYPE_DATETIME
	MYSQL_TYPE_YEAR        byte = common.COLUMN_TYPE_YEAR
	MYSQL_TYPE_NEWDATE     byte = common.COLUMN_TYPE_NEWDATE
	MYSQL_TYPE_VARCHAR     byte = common.COLUMN_TYPE_VARCHAR
	MYSQL_TYPE_BIT         byte = common.COLUMN_TYPE_BIT
	MYSQL_TYPE_NEWDECIMAL  byte = common.COLUMN_TYPE_NEWDECIMAL
	MYSQL_TYPE_ENUM        byte = common.COLUMN_TYPE_ENUM
	MYSQL_TYPE_SET         byte = common.COLUMN_TYPE_SET
	MYSQL_TYPE_TINY_BLOB   byte = common.COLUMN_TYPE_TINY_BLOB
	MYSQL_TYPE_MEDIUM_BLOB byte = common.COLUMN_TYPE_MEDIUM_BLOB
	MYSQL_TYPE_LONG_BLOB   byte = common.COLUMN_TYPE_LONG_BLOB
	MYSQL_TYPE_BLOB        byte = common.COLUMN_TYPE_BLOB
	MYSQL_TYPE_VAR_STRING  byte = common.COLUMN_TYPE_VAR_STRING // VARCHAR/TEXT
	MYSQL_TYPE_STRING      byte = common.COLUMN_TYPE_STRING     // CHAR
	MYSQL_TYPE_GEOMETRY    byte = common.COLUMN_TYPE_GEOMETRY
)

// ColumnFlags preserves the public uint16 aliases. New consumers use common's field flags.
const (
	FLAG_NOT_NULL       uint16 = uint16(common.NotNullFlag)
	FLAG_PRI_KEY        uint16 = uint16(common.PriKeyFlag)
	FLAG_UNIQUE_KEY     uint16 = uint16(common.UniqueKeyFlag)
	FLAG_MULTIPLE_KEY   uint16 = uint16(common.MultipleKeyFlag)
	FLAG_BLOB           uint16 = uint16(common.BlobFlag)
	FLAG_UNSIGNED       uint16 = uint16(common.UnsignedFlag)
	FLAG_ZEROFILL       uint16 = uint16(common.ZerofillFlag)
	FLAG_BINARY         uint16 = uint16(common.BinaryFlag)
	FLAG_ENUM           uint16 = uint16(common.EnumFlag)
	FLAG_AUTO_INCREMENT uint16 = uint16(common.AutoIncrementFlag)
	FLAG_TIMESTAMP      uint16 = uint16(common.TimestampFlag)
	FLAG_SET            uint16 = uint16(common.SetFlag)
)

// WriteColumnDefinitionPacket 编码列定义包
// 严格按照 MySQL Protocol::ColumnDefinition41 格式
func (e *MySQLResultSetEncoder) WriteColumnDefinitionPacket(col *ColumnDefinition) []byte {
	var data []byte

	// 1. catalog (lenenc-str) - 总是 "def"
	data = append(data, e.WriteLenEncString(col.Catalog)...)

	// 2. schema (lenenc-str)
	data = append(data, e.WriteLenEncString(col.Schema)...)

	// 3. table (lenenc-str)
	data = append(data, e.WriteLenEncString(col.Table)...)

	// 4. org_table (lenenc-str)
	data = append(data, e.WriteLenEncString(col.OrgTable)...)

	// 5. name (lenenc-str) - 列名
	data = append(data, e.WriteLenEncString(col.Name)...)

	// 6. org_name (lenenc-str)
	data = append(data, e.WriteLenEncString(col.OrgName)...)

	// 7. length of fixed-length fields (always 0x0C = 12 bytes)
	data = append(data, 0x0C)

	// 8. character_set (2 bytes, little-endian)
	data = append(data, byte(col.CharacterSet), byte(col.CharacterSet>>8))

	// 9. column_length (4 bytes, little-endian)
	data = append(data,
		byte(col.ColumnLength),
		byte(col.ColumnLength>>8),
		byte(col.ColumnLength>>16),
		byte(col.ColumnLength>>24))

	// 10. type (1 byte)
	data = append(data, col.ColumnType)

	// 11. flags (2 bytes, little-endian)
	data = append(data, byte(col.Flags), byte(col.Flags>>8))

	// 12. decimals (1 byte)
	data = append(data, col.Decimals)

	// 13. filler (2 bytes, always 0x00 0x00)
	data = append(data, 0x00, 0x00)

	return data
}

// EncodeColumnDefinitionPacket 编码列定义并附加包头
func (e *MySQLResultSetEncoder) EncodeColumnDefinitionPacket(col *ColumnDefinition, sequenceId byte) []byte {
	payload := e.WriteColumnDefinitionPacket(col)
	return addPacketHeader(payload, sequenceId)
}

// ============================================================================
// EOF Packet
// ============================================================================
// MySQL 5.x EOF Packet 格式：
// 0xFE + warnings(2) + status_flags(2)

// WriteEOFPacket 编码 EOF 包（MySQL 5.x 风格）
func (e *MySQLResultSetEncoder) WriteEOFPacket(warnings uint16, statusFlags uint16) []byte {
	data := make([]byte, 5)
	data[0] = 0xFE // EOF marker

	// warnings (2 bytes, little-endian)
	binary.LittleEndian.PutUint16(data[1:3], warnings)

	// status_flags (2 bytes, little-endian)
	binary.LittleEndian.PutUint16(data[3:5], statusFlags)

	return data
}

// ServerStatus preserves the public uint16 aliases. New consumers use common's status flags.
const (
	SERVER_STATUS_IN_TRANS             uint16 = common.SERVER_STATUS_IN_TRANS
	SERVER_STATUS_AUTOCOMMIT           uint16 = common.SERVER_STATUS_AUTOCOMMIT
	SERVER_MORE_RESULTS_EXISTS         uint16 = common.SERVER_MORE_RESULTS_EXISTS
	SERVER_STATUS_NO_GOOD_INDEX_USED   uint16 = common.SERVER_STATUS_NO_GOOD_INDEX_USED
	SERVER_STATUS_NO_INDEX_USED        uint16 = common.SERVER_STATUS_NO_INDEX_USED
	SERVER_STATUS_CURSOR_EXISTS        uint16 = common.SERVER_STATUS_CURSOR_EXISTS
	SERVER_STATUS_LAST_ROW_SENT        uint16 = common.SERVER_STATUS_LAST_ROW_SENT
	SERVER_STATUS_DB_DROPPED           uint16 = common.SERVER_STATUS_DB_DROPPED
	SERVER_STATUS_NO_BACKSLASH_ESCAPES uint16 = common.SERVER_STATUS_NO_BACKSLASH_ESCAPES
	SERVER_STATUS_METADATA_CHANGED     uint16 = common.SERVER_STATUS_METADATA_CHANGED
	SERVER_QUERY_WAS_SLOW              uint16 = common.SERVER_QUERY_WAS_SLOW
	SERVER_PS_OUT_PARAMS               uint16 = common.SERVER_PS_OUT_PARAMS
)

// ============================================================================
// OK Packet (MySQL 8.x style, can also be used in 5.x)
// ============================================================================
// OK Packet 格式：
// 0x00 + affected_rows(lenenc) + last_insert_id(lenenc) + status_flags(2) + warnings(2)

// WriteOKPacket 编码 OK 包
func (e *MySQLResultSetEncoder) WriteOKPacket(affectedRows, lastInsertID uint64, statusFlags, warnings uint16) []byte {
	data := []byte{0x00} // OK marker

	// affected_rows (lenenc-int)
	data = append(data, e.WriteLenEncInt(affectedRows)...)

	// last_insert_id (lenenc-int)
	data = append(data, e.WriteLenEncInt(lastInsertID)...)

	// status_flags (2 bytes, little-endian)
	data = append(data, byte(statusFlags), byte(statusFlags>>8))

	// warnings (2 bytes, little-endian)
	data = append(data, byte(warnings), byte(warnings>>8))

	return data
}

// ============================================================================
// Row Data Packet (Text Protocol)
// ============================================================================
// 文本协议的行数据：每列一个 lenenc-str
// NULL 值编码为 0xFB

// WriteRowDataPacket 编码行数据包（文本协议）
// values: 每列的值，interface{} 会被转换为字符串
func (e *MySQLResultSetEncoder) WriteRowDataPacket(values []interface{}) []byte {
	var data []byte

	for _, value := range values {
		if value == nil {
			data = append(data, 0xFB)
		} else if raw, ok := value.([]byte); ok {
			data = append(data, WriteLenEncBytes(raw)...)
		} else {
			strValue := fmt.Sprintf("%v", value)
			data = append(data, WriteLenEncString(strValue)...)
		}
	}

	return data
}

// WriteLenEncInt 写入 Length-Encoded Integer
func WriteLenEncInt(n uint64) []byte {
	switch {
	case n < 251:
		return []byte{byte(n)}

	case n < (1 << 16):
		return append([]byte{0xFC}, byte(n), byte(n>>8))

	case n < (1 << 24):
		return append([]byte{0xFD}, byte(n), byte(n>>8), byte(n>>16))

	default:
		return []byte{
			0xFE,
			byte(n),
			byte(n >> 8),
			byte(n >> 16),
			byte(n >> 24),
			byte(n >> 32),
			byte(n >> 40),
			byte(n >> 48),
			byte(n >> 56),
		}
	}
}

// WriteLenEncString 写入 Length-Encoded String
func WriteLenEncString(s string) []byte {
	return WriteLenEncBytes([]byte(s))
}

// WriteLenEncBytes writes length-encoded raw bytes without string conversion.
func WriteLenEncBytes(b []byte) []byte {
	lenEnc := WriteLenEncInt(uint64(len(b)))
	return append(lenEnc, b...)
}

// EncodeRowDataPacket 编码行数据并附加包头
func (e *MySQLResultSetEncoder) EncodeRowDataPacket(values []interface{}, sequenceId byte) []byte {
	payload := e.WriteRowDataPacket(values)
	return addPacketHeader(payload, sequenceId)
}

// EncodeBinaryRowPacket encodes one row of a COM_STMT_FETCH result.  Text
// protocol rows use one length-encoded string per column; prepared-statement
// cursors use the binary protocol instead.  The null bitmap starts at bit 2,
// as required by the MySQL binary row format (bits 0 and 1 are reserved).
func (e *MySQLResultSetEncoder) EncodeBinaryRowPacket(values []interface{}, columns []*ColumnDefinition, sequenceID byte) []byte {
	columnCount := len(columns)
	nullBitmapLength := (columnCount + 7 + 2) / 8
	payload := make([]byte, 1+nullBitmapLength)
	payload[0] = 0x00
	for index, column := range columns {
		var value interface{}
		if index < len(values) {
			value = values[index]
		}
		if value == nil {
			bit := index + 2
			payload[1+bit/8] |= 1 << (bit % 8)
			continue
		}
		fieldType := byte(common.COLUMN_TYPE_VAR_STRING)
		unsigned := false
		if column != nil {
			fieldType = column.ColumnType
			unsigned = column.Flags&uint16(common.UnsignedFlag) != 0
		}
		payload = append(payload, encodeBinaryValue(value, fieldType, unsigned)...)
	}
	return addPacketHeader(payload, sequenceID)
}

func encodeBinaryValue(value interface{}, fieldType byte, unsigned bool) []byte {
	var output []byte
	switch fieldType {
	case common.COLUMN_TYPE_TINY:
		if unsigned {
			return []byte{byte(binaryUnsignedValue(value))}
		}
		return []byte{byte(int8(binarySignedValue(value)))}
	case common.COLUMN_TYPE_SHORT:
		output = make([]byte, 2)
		if unsigned {
			binary.LittleEndian.PutUint16(output, uint16(binaryUnsignedValue(value)))
		} else {
			binary.LittleEndian.PutUint16(output, uint16(binarySignedValue(value)))
		}
		return output
	case common.COLUMN_TYPE_INT24:
		output = make([]byte, 4)
		if unsigned {
			binary.LittleEndian.PutUint32(output, uint32(binaryUnsignedValue(value)))
		} else {
			binary.LittleEndian.PutUint32(output, uint32(binarySignedValue(value)))
		}
		return output[:3]
	case common.COLUMN_TYPE_LONG:
		output = make([]byte, 4)
		if unsigned {
			binary.LittleEndian.PutUint32(output, uint32(binaryUnsignedValue(value)))
		} else {
			binary.LittleEndian.PutUint32(output, uint32(binarySignedValue(value)))
		}
		return output
	case common.COLUMN_TYPE_LONGLONG:
		output = make([]byte, 8)
		if unsigned {
			binary.LittleEndian.PutUint64(output, binaryUnsignedValue(value))
		} else {
			binary.LittleEndian.PutUint64(output, uint64(binarySignedValue(value)))
		}
		return output
	case common.COLUMN_TYPE_FLOAT:
		output = make([]byte, 4)
		binary.LittleEndian.PutUint32(output, math.Float32bits(float32(binaryFloatValue(value))))
		return output
	case common.COLUMN_TYPE_DOUBLE:
		output = make([]byte, 8)
		binary.LittleEndian.PutUint64(output, math.Float64bits(binaryFloatValue(value)))
		return output
	case common.COLUMN_TYPE_DATE, common.COLUMN_TYPE_NEWDATE:
		return encodeBinaryDate(value)
	case common.COLUMN_TYPE_DATETIME, common.COLUMN_TYPE_TIMESTAMP:
		return encodeBinaryDateTime(value)
	case common.COLUMN_TYPE_TIME:
		return encodeBinaryTime(value)
	case common.COLUMN_TYPE_VECTOR:
		if raw, ok := value.([]byte); ok {
			return WriteLenEncBytes(raw)
		}
		return WriteLenEncString(binaryStringValue(value))
	default:
		return WriteLenEncString(binaryStringValue(value))
	}
}

func binaryStringValue(value interface{}) string {
	switch typed := value.(type) {
	case []byte:
		return string(typed)
	case string:
		return typed
	case time.Time:
		return typed.Format("2006-01-02 15:04:05.999999")
	default:
		return fmt.Sprint(value)
	}
}

func binarySignedValue(value interface{}) int64 {
	switch typed := value.(type) {
	case int:
		return int64(typed)
	case int8:
		return int64(typed)
	case int16:
		return int64(typed)
	case int32:
		return int64(typed)
	case int64:
		return typed
	case uint:
		return int64(typed)
	case uint8:
		return int64(typed)
	case uint16:
		return int64(typed)
	case uint32:
		return int64(typed)
	case uint64:
		return int64(typed)
	case float32:
		return int64(typed)
	case float64:
		return int64(typed)
	case bool:
		if typed {
			return 1
		}
		return 0
	default:
		parsed, _ := strconv.ParseInt(strings.TrimSpace(binaryStringValue(value)), 10, 64)
		return parsed
	}
}

func binaryUnsignedValue(value interface{}) uint64 {
	switch typed := value.(type) {
	case uint:
		return uint64(typed)
	case uint8:
		return uint64(typed)
	case uint16:
		return uint64(typed)
	case uint32:
		return uint64(typed)
	case uint64:
		return typed
	default:
		return uint64(binarySignedValue(value))
	}
}

func binaryFloatValue(value interface{}) float64 {
	switch typed := value.(type) {
	case float32:
		return float64(typed)
	case float64:
		return typed
	default:
		parsed, _ := strconv.ParseFloat(strings.TrimSpace(binaryStringValue(value)), 64)
		return parsed
	}
}

func binaryTimeValue(value interface{}) (time.Time, bool) {
	if typed, ok := value.(time.Time); ok {
		return typed, true
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
		"15:04:05.999999",
		"15:04:05",
	} {
		if parsed, err := time.ParseInLocation(layout, binaryStringValue(value), time.UTC); err == nil {
			return parsed, true
		}
	}
	return time.Time{}, false
}

func encodeBinaryDate(value interface{}) []byte {
	parsed, ok := binaryTimeValue(value)
	if !ok {
		return []byte{0}
	}
	return []byte{4, byte(parsed.Year()), byte(parsed.Year() >> 8), byte(parsed.Month()), byte(parsed.Day())}
}

func encodeBinaryDateTime(value interface{}) []byte {
	parsed, ok := binaryTimeValue(value)
	if !ok {
		return []byte{0}
	}
	if parsed.Nanosecond() == 0 {
		return []byte{7, byte(parsed.Year()), byte(parsed.Year() >> 8), byte(parsed.Month()), byte(parsed.Day()), byte(parsed.Hour()), byte(parsed.Minute()), byte(parsed.Second())}
	}
	microseconds := parsed.Nanosecond() / 1000
	result := []byte{11, byte(parsed.Year()), byte(parsed.Year() >> 8), byte(parsed.Month()), byte(parsed.Day()), byte(parsed.Hour()), byte(parsed.Minute()), byte(parsed.Second()), 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(result[8:12], uint32(microseconds))
	return result
}

func encodeBinaryTime(value interface{}) []byte {
	parsed, ok := binaryTimeValue(value)
	if !ok {
		return []byte{0}
	}
	result := make([]byte, 9)
	result[0] = 8
	result[6] = byte(parsed.Hour())
	result[7] = byte(parsed.Minute())
	result[8] = byte(parsed.Second())
	if parsed.Nanosecond() != 0 {
		result = make([]byte, 13)
		result[0] = 12
		result[6] = byte(parsed.Hour())
		result[7] = byte(parsed.Minute())
		result[8] = byte(parsed.Second())
		binary.LittleEndian.PutUint32(result[9:13], uint32(parsed.Nanosecond()/1000))
	}
	return result
}

// valueToString 将 interface{} 值转换为字符串（用于文本协议）
func (e *MySQLResultSetEncoder) valueToString(value interface{}) string {
	if value == nil {
		return ""
	}

	switch v := value.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case int:
		return fmt.Sprintf("%d", v)
	case int8:
		return fmt.Sprintf("%d", v)
	case int16:
		return fmt.Sprintf("%d", v)
	case int32:
		return fmt.Sprintf("%d", v)
	case int64:
		return fmt.Sprintf("%d", v)
	case uint:
		return fmt.Sprintf("%d", v)
	case uint8:
		return fmt.Sprintf("%d", v)
	case uint16:
		return fmt.Sprintf("%d", v)
	case uint32:
		return fmt.Sprintf("%d", v)
	case uint64:
		return fmt.Sprintf("%d", v)
	case float32:
		return fmt.Sprintf("%g", v)
	case float64:
		return fmt.Sprintf("%g", v)
	case bool:
		if v {
			return "1"
		}
		return "0"
	default:
		return fmt.Sprintf("%v", v)
	}
}

// ============================================================================
// 辅助函数：根据 Go 类型推断 MySQL 字段类型
// ============================================================================

// InferMySQLType 根据 Go 值类型推断 MySQL 字段类型
func (e *MySQLResultSetEncoder) InferMySQLType(value interface{}) byte {
	if value == nil {
		return common.COLUMN_TYPE_NULL
	}

	switch value.(type) {
	case bool:
		return common.COLUMN_TYPE_TINY
	case int8:
		return common.COLUMN_TYPE_SHORT
	case uint8:
		return common.COLUMN_TYPE_SHORT
	case int16:
		return common.COLUMN_TYPE_SHORT
	case uint16:
		return common.COLUMN_TYPE_SHORT
	case int, int32:
		return common.COLUMN_TYPE_LONG
	case uint, uint32:
		return common.COLUMN_TYPE_LONG
	case int64:
		return common.COLUMN_TYPE_LONGLONG
	case uint64:
		return common.COLUMN_TYPE_LONGLONG
	case float32:
		return common.COLUMN_TYPE_FLOAT
	case float64:
		return common.COLUMN_TYPE_DOUBLE
	case []byte:
		return common.COLUMN_TYPE_BLOB
	case string:
		return common.COLUMN_TYPE_VAR_STRING
	default:
		return common.COLUMN_TYPE_VAR_STRING
	}
}

// InferColumnLength 根据类型推断列长度
func (e *MySQLResultSetEncoder) InferColumnLength(fieldType byte) uint32 {
	switch fieldType {
	case common.COLUMN_TYPE_TINY:
		return 4 // TINYINT 最大 4 字符 (-128)
	case common.COLUMN_TYPE_SHORT:
		return 6 // SMALLINT 最大 6 字符 (-32768)
	case common.COLUMN_TYPE_LONG:
		return 11 // INT 最大 11 字符 (-2147483648)
	case common.COLUMN_TYPE_LONGLONG:
		return 20 // BIGINT 最大 20 字符
	case common.COLUMN_TYPE_FLOAT:
		return 12 // FLOAT
	case common.COLUMN_TYPE_DOUBLE:
		return 22 // DOUBLE
	case common.COLUMN_TYPE_DATE:
		return 10 // YYYY-MM-DD
	case common.COLUMN_TYPE_TIME:
		return 10 // HH:MM:SS
	case common.COLUMN_TYPE_DATETIME, common.COLUMN_TYPE_TIMESTAMP:
		return 19 // YYYY-MM-DD HH:MM:SS
	case common.COLUMN_TYPE_VAR_STRING, common.COLUMN_TYPE_STRING:
		return 255 // VARCHAR 默认长度
	case common.COLUMN_TYPE_BLOB:
		return 65535 // BLOB
	default:
		return 255
	}
}

// CreateColumnDefinition 创建列定义（便捷方法）
func (e *MySQLResultSetEncoder) CreateColumnDefinition(
	name string,
	fieldType byte,
	flags uint16,
) *ColumnDefinition {
	return &ColumnDefinition{
		Catalog:      "def",
		Schema:       "",
		Table:        "",
		OrgTable:     "",
		Name:         name,
		OrgName:      name,
		CharacterSet: 0x21, // UTF-8
		ColumnLength: e.InferColumnLength(fieldType),
		ColumnType:   fieldType,
		Flags:        flags,
		Decimals:     0,
	}
}

// CreateColumnDefinitionFromValue 根据值自动创建列定义
func (e *MySQLResultSetEncoder) CreateColumnDefinitionFromValue(name string, value interface{}) *ColumnDefinition {
	fieldType := e.InferMySQLType(value)
	flags := uint16(0)

	// 对于数值类型，可以设置 NOT_NULL 标志（如果值不为 nil）
	if value != nil {
		switch fieldType {
		case common.COLUMN_TYPE_TINY, common.COLUMN_TYPE_SHORT, common.COLUMN_TYPE_LONG,
			common.COLUMN_TYPE_LONGLONG, common.COLUMN_TYPE_FLOAT, common.COLUMN_TYPE_DOUBLE:
			flags = uint16(common.NotNullFlag)
		}
	}

	return e.CreateColumnDefinition(name, fieldType, flags)
}

// ============================================================================
// 完整的 ResultSet 发送流程
// ============================================================================

// ResultSetData 结果集数据
type ResultSetData struct {
	Columns []string        // 列名
	Rows    [][]interface{} // 行数据
}

// SendResultSetPackets 生成完整的 ResultSet 包序列
// 返回所有需要发送的包（不包括 MySQL packet header）
func (e *MySQLResultSetEncoder) SendResultSetPackets(data *ResultSetData) [][]byte {
	var packets [][]byte

	// 1. Column Count Packet
	columnCount := uint64(len(data.Columns))
	packets = append(packets, e.WriteLenEncInt(columnCount))

	// 2. Column Definition Packets
	// 从第一行数据推断列类型
	for i, colName := range data.Columns {
		var colDef *ColumnDefinition

		if len(data.Rows) > 0 && i < len(data.Rows[0]) {
			// 根据第一行数据推断类型
			colDef = e.CreateColumnDefinitionFromValue(colName, data.Rows[0][i])
		} else {
			// 没有数据，默认为 VARCHAR
			colDef = e.CreateColumnDefinition(colName, common.COLUMN_TYPE_VAR_STRING, 0)
		}

		packets = append(packets, e.WriteColumnDefinitionPacket(colDef))
	}

	// 3. EOF Packet (after column definitions)
	// status_flags: SERVER_STATUS_AUTOCOMMIT
	packets = append(packets, e.WriteEOFPacket(0, common.SERVER_STATUS_AUTOCOMMIT))

	// 4. Row Data Packets
	for _, row := range data.Rows {
		packets = append(packets, e.WriteRowDataPacket(row))
	}

	// 5. EOF Packet (after rows)
	packets = append(packets, e.WriteEOFPacket(0, common.SERVER_STATUS_AUTOCOMMIT))

	return packets
}

// ============================================================================
// 工具函数：计算 lenenc-int 编码后的长度
// ============================================================================

// LenEncIntSize 返回 lenenc-int 编码后的字节数
func (e *MySQLResultSetEncoder) LenEncIntSize(value uint64) int {
	if value < 251 {
		return 1
	} else if value < (1 << 16) {
		return 3
	} else if value < (1 << 24) {
		return 4
	} else {
		return 9
	}
}

// LenEncStringSize 返回 lenenc-str 编码后的字节数
func (e *MySQLResultSetEncoder) LenEncStringSize(str string) int {
	if str == "" {
		return 1
	}
	length := uint64(len(str))
	return e.LenEncIntSize(length) + len(str)
}

// ============================================================================
// 特殊值处理
// ============================================================================

// IsNaN 检查浮点数是否为 NaN
func (e *MySQLResultSetEncoder) IsNaN(value interface{}) bool {
	switch v := value.(type) {
	case float32:
		return math.IsNaN(float64(v))
	case float64:
		return math.IsNaN(v)
	default:
		return false
	}
}

// IsInf 检查浮点数是否为无穷大
func (e *MySQLResultSetEncoder) IsInf(value interface{}) bool {
	switch v := value.(type) {
	case float32:
		return math.IsInf(float64(v), 0)
	case float64:
		return math.IsInf(v, 0)
	default:
		return false
	}
}
