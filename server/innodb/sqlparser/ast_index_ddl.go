package sqlparser

import (
	"fmt"
	"strconv"
	"strings"
)

// CreateVectorIndex is the parsed form of
// CREATE VECTOR INDEX name ON table (column) USING HNSW WITH (...).
type CreateVectorIndex struct {
	Name           string
	Table          TableName
	Column         string
	Using          string
	Metric         string
	M              int
	EfConstruction int
	Raw            string
}

func (node *CreateVectorIndex) iStatement() {}
func (node *CreateVectorIndex) Format(buf *TrackedBuffer) {
	if node != nil {
		buf.Myprintf("create vector index %s on %v (%s)", node.Name, node.Table, node.Column)
	}
}
func (node *CreateVectorIndex) walkSubtree(visit Visit) error {
	if node == nil {
		return nil
	}
	return Walk(visit, node.Table)
}

func tryParseVectorIndexForExecution(query string) (*CreateVectorIndex, bool, error) {
	tokens, err := scanShowExecutionTokens(query)
	if err != nil || len(tokens) < 2 {
		return nil, false, err
	}
	if !strings.EqualFold(tokens[0].text, "create") || !strings.EqualFold(tokens[1].text, "vector") {
		return nil, false, nil
	}
	statement := &CreateVectorIndex{Raw: query}
	index := 2
	if index >= len(tokens) || (!strings.EqualFold(tokens[index].text, "index") && !strings.EqualFold(tokens[index].text, "key")) {
		return nil, true, fmt.Errorf("vector index name target missing")
	}
	index++
	name, next, ok := parseShowQualifiedName(tokens, index)
	if !ok || name.Name.String() == "" || name.Qualifier.String() != "" {
		return nil, true, fmt.Errorf("invalid vector index name")
	}
	statement.Name = strings.Trim(name.Name.String(), "`")
	index = next
	if index >= len(tokens) || !strings.EqualFold(tokens[index].text, "on") {
		return nil, true, fmt.Errorf("vector index ON target missing")
	}
	table, next, ok := parseShowQualifiedName(tokens, index+1)
	if !ok || table.Name.String() == "" {
		return nil, true, fmt.Errorf("vector index table target missing")
	}
	statement.Table = table
	index = next
	if index >= len(tokens) || tokens[index].text != "(" {
		return nil, true, fmt.Errorf("vector index column list missing")
	}
	index++
	if index >= len(tokens) || tokens[index].text == ")" {
		return nil, true, fmt.Errorf("vector index column list invalid")
	}
	statement.Column = strings.Trim(tokens[index].text, "`")
	index++
	if index >= len(tokens) || tokens[index].text != ")" {
		return nil, true, fmt.Errorf("vector index column list invalid")
	}
	index++
	if index < len(tokens) && strings.EqualFold(tokens[index].text, "using") {
		index++
		if index >= len(tokens) {
			return nil, true, fmt.Errorf("vector index USING target missing")
		}
		statement.Using = strings.Trim(tokens[index].text, "`")
		index++
	}
	if index < len(tokens) && strings.EqualFold(tokens[index].text, "with") {
		index++
		if index >= len(tokens) || tokens[index].text != "(" {
			return nil, true, fmt.Errorf("vector index option list missing")
		}
		index++
		for index < len(tokens) && tokens[index].text != ")" {
			if tokens[index].text == "," {
				index++
				continue
			}
			option := strings.ToLower(strings.Trim(tokens[index].text, "`"))
			index++
			if index >= len(tokens) || !isVectorIndexEqualsToken(tokens[index]) {
				return nil, true, fmt.Errorf("vector index option %s requires a value", option)
			}
			index++
			if index >= len(tokens) {
				return nil, true, fmt.Errorf("vector index option %s requires a value", option)
			}
			value := tokens[index].text
			index++
			switch option {
			case "metric":
				statement.Metric = strings.Trim(value, "'\"")
			case "m":
				parsed, err := strconv.Atoi(strings.TrimSpace(value))
				if err != nil || parsed <= 0 {
					return nil, true, fmt.Errorf("vector index option m must be a positive integer")
				}
				statement.M = parsed
			case "ef_construction":
				parsed, err := strconv.Atoi(strings.TrimSpace(value))
				if err != nil || parsed <= 0 {
					return nil, true, fmt.Errorf("vector index option ef_construction must be a positive integer")
				}
				statement.EfConstruction = parsed
			default:
				return nil, true, fmt.Errorf("unknown vector index option %s", option)
			}
		}
		if index >= len(tokens) {
			return nil, true, fmt.Errorf("vector index option list is not closed")
		}
		index++
	}
	if index != len(tokens) {
		return nil, true, fmt.Errorf("unexpected token after CREATE VECTOR INDEX")
	}
	return statement, true, nil
}

func isVectorIndexEqualsToken(token showExecutionToken) bool {
	return token.text == "=" || token.kind == '='
}

type IndexDDLStatement struct {
	Action      string
	Name        string
	Table       TableName
	Columns     []string
	Unique      bool
	FullText    bool
	IfExists    bool
	IfNotExists bool
	Visibility  string
	Raw         string
}

func (node *IndexDDLStatement) iStatement() {}
func (node *IndexDDLStatement) Format(buf *TrackedBuffer) {
	if node != nil {
		buf.Myprintf("%s index %s on %v", node.Action, node.Name, node.Table)
	}
}
func (node *IndexDDLStatement) walkSubtree(visit Visit) error {
	if node == nil {
		return nil
	}
	return Walk(visit, node.Table)
}

func tryParseIndexDDLForExecution(query string) (*IndexDDLStatement, bool, error) {
	tokens, err := scanShowExecutionTokens(query)
	if err != nil || len(tokens) < 4 {
		return nil, false, err
	}
	action := strings.ToLower(tokens[0].text)
	if action != "create" && action != "drop" {
		return nil, false, nil
	}
	index := 1
	statement := &IndexDDLStatement{Action: action, Raw: query}
	if action == "create" {
		if index < len(tokens) && strings.EqualFold(tokens[index].text, "unique") {
			statement.Unique = true
			index++
		}
		if index < len(tokens) && strings.EqualFold(tokens[index].text, "fulltext") {
			statement.FullText = true
			index++
		}
		if index >= len(tokens) || (!strings.EqualFold(tokens[index].text, "index") && !strings.EqualFold(tokens[index].text, "key")) {
			return nil, false, nil
		}
		index++
		if index+2 < len(tokens) && strings.EqualFold(tokens[index].text, "if") && strings.EqualFold(tokens[index+1].text, "not") && strings.EqualFold(tokens[index+2].text, "exists") {
			statement.IfNotExists = true
			index += 3
		}
	} else {
		if index >= len(tokens) || !strings.EqualFold(tokens[index].text, "index") {
			return nil, false, nil
		}
		index++
		if index+1 < len(tokens) && strings.EqualFold(tokens[index].text, "if") && strings.EqualFold(tokens[index+1].text, "exists") {
			statement.IfExists = true
			index += 2
		}
	}
	name, next, ok := parseShowQualifiedName(tokens, index)
	if !ok || name.Name.String() == "" || name.Qualifier.String() != "" {
		return nil, true, fmt.Errorf("invalid index name")
	}
	statement.Name = strings.Trim(name.Name.String(), "`")
	index = next
	if index >= len(tokens) || !strings.EqualFold(tokens[index].text, "on") {
		return nil, true, fmt.Errorf("index ON target missing")
	}
	table, next, ok := parseShowQualifiedName(tokens, index+1)
	if !ok || table.Name.String() == "" {
		return nil, true, fmt.Errorf("index table target missing")
	}
	statement.Table = table
	index = next
	if action == "drop" {
		return statement, true, nil
	}
	if index >= len(tokens) || tokens[index].text != "(" {
		return nil, true, fmt.Errorf("index column list missing")
	}
	depth := 1
	index++
	for index < len(tokens) && depth > 0 {
		if tokens[index].text == ")" {
			depth--
			index++
			continue
		}
		if tokens[index].text == "(" {
			depth++
		}
		if depth == 1 && tokens[index].text != "," {
			statement.Columns = append(statement.Columns, strings.Trim(tokens[index].text, "`"))
		}
		index++
	}
	if depth != 0 || len(statement.Columns) == 0 {
		return nil, true, fmt.Errorf("index column list invalid")
	}
	if index < len(tokens) && (strings.EqualFold(tokens[index].text, "visible") || strings.EqualFold(tokens[index].text, "invisible")) {
		statement.Visibility = strings.ToLower(tokens[index].text)
	}
	return statement, true, nil
}
