package postgres

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var ddlReviewHeaderPattern = regexp.MustCompile(`^-- DDL-Review: task=T-[1-9][0-9]* reviewed-by=@[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

type ddlTokenKind uint8

const (
	ddlIdentifier ddlTokenKind = iota + 1
	ddlNumber
	ddlString
	ddlSymbol
)

type ddlToken struct {
	kind  ddlTokenKind
	text  string
	start int
	end   int
}

type ddlParser struct {
	source string
	tokens []ddlToken
	index  int
	mode   ddlMode
}

type ddlMode uint8

const (
	ddlMigrationMode ddlMode = iota + 1
	ddlRollbackMode
)

// ValidateMigrationDDL accepts only the forward DDL subset used by Loom
// migrations. Unsupported SQL fails closed before it reaches PostgreSQL.
func ValidateMigrationDDL(source string) error {
	_, err := parseDDL(source, ddlMigrationMode)
	return err
}

// ValidateRollbackDDL accepts only table, index, and sequence removal used by
// explicit reverse migrations. It does not permit CASCADE or other side effects.
func ValidateRollbackDDL(source string) error {
	_, err := parseDDL(source, ddlRollbackMode)
	return err
}

func parseDDL(source string, mode ddlMode) ([]string, error) {
	tokens, err := tokenizeDDL(source)
	if err != nil {
		return nil, err
	}
	if len(tokens) == 0 {
		return nil, fmt.Errorf("DDL is empty")
	}

	parser := ddlParser{source: source, tokens: tokens, mode: mode}
	statements := make([]string, 0, 4)
	for parser.index < len(parser.tokens) {
		if parser.acceptSymbol(";") {
			return nil, parser.errorAtPrevious("empty DDL statement")
		}
		start := parser.tokens[parser.index].start
		if err := parser.parseStatement(); err != nil {
			return nil, err
		}
		end := parser.tokens[parser.index-1].end
		terminated := parser.acceptSymbol(";")
		if terminated {
			end = parser.tokens[parser.index-1].end
		}
		statements = append(statements, strings.TrimSpace(source[start:end]))
		if parser.index < len(parser.tokens) && !terminated {
			return nil, parser.errorAtCurrent("expected semicolon between DDL statements")
		}
	}
	return statements, nil
}

func tokenizeDDL(source string) ([]ddlToken, error) {
	tokens := make([]ddlToken, 0, len(source)/4)
	for index := 0; index < len(source); {
		current := source[index]
		if current == ' ' || current == '\t' || current == '\r' || current == '\n' || current == '\f' {
			index++
			continue
		}
		if current == '-' && index+1 < len(source) && source[index+1] == '-' {
			if index == 0 {
				lineEnd := strings.IndexByte(source, '\n')
				if lineEnd < 0 {
					lineEnd = len(source)
				}
				header := strings.TrimSuffix(source[:lineEnd], "\r")
				if ddlReviewHeaderPattern.MatchString(header) {
					index = lineEnd
					continue
				}
			}
			return nil, fmt.Errorf("DDL comments are outside the whitelist at byte %d", index)
		}
		if current == '/' && index+1 < len(source) && source[index+1] == '*' {
			return nil, fmt.Errorf("DDL comments are outside the whitelist at byte %d", index)
		}
		if isDDLIdentifierStart(current) {
			start := index
			index++
			for index < len(source) && isDDLIdentifierPart(source[index]) {
				index++
			}
			tokens = append(tokens, ddlToken{kind: ddlIdentifier, text: source[start:index], start: start, end: index})
			continue
		}
		if current >= '0' && current <= '9' {
			start := index
			index++
			for index < len(source) && source[index] >= '0' && source[index] <= '9' {
				index++
			}
			tokens = append(tokens, ddlToken{kind: ddlNumber, text: source[start:index], start: start, end: index})
			continue
		}
		if current == '\'' {
			start := index
			index++
			var value strings.Builder
			closed := false
			for index < len(source) {
				if source[index] == '\\' {
					return nil, fmt.Errorf("backslash string escapes are outside the whitelist at byte %d", index)
				}
				if source[index] != '\'' {
					value.WriteByte(source[index])
					index++
					continue
				}
				if index+1 < len(source) && source[index+1] == '\'' {
					value.WriteByte('\'')
					index += 2
					continue
				}
				index++
				closed = true
				break
			}
			if !closed {
				return nil, fmt.Errorf("unterminated string literal at byte %d", start)
			}
			tokens = append(tokens, ddlToken{kind: ddlString, text: value.String(), start: start, end: index})
			continue
		}
		if strings.ContainsRune("(),;", rune(current)) {
			tokens = append(tokens, ddlToken{kind: ddlSymbol, text: string(current), start: index, end: index + 1})
			index++
			continue
		}
		return nil, fmt.Errorf("unsupported DDL character %q at byte %d", current, index)
	}
	return tokens, nil
}

func (parser *ddlParser) parseStatement() error {
	if parser.mode == ddlRollbackMode {
		return parser.parseDrop()
	}
	if !parser.acceptKeyword("CREATE") {
		return parser.errorAtCurrent("only CREATE TABLE, CREATE INDEX, and CREATE SEQUENCE are allowed in migrations")
	}
	if parser.acceptKeyword("UNIQUE") {
		if !parser.acceptKeyword("INDEX") {
			return parser.errorAtCurrent("UNIQUE must be followed by INDEX")
		}
		return parser.parseIndexTail()
	}
	if parser.acceptKeyword("TABLE") {
		return parser.parseCreateTableTail()
	}
	if parser.acceptKeyword("INDEX") {
		return parser.parseIndexTail()
	}
	if parser.acceptKeyword("SEQUENCE") {
		if err := parser.parseIfNotExists(); err != nil {
			return err
		}
		if _, err := parser.identifier("sequence name"); err != nil {
			return err
		}
		return nil
	}
	return parser.errorAtCurrent("CREATE construct is outside the migration whitelist")
}

func (parser *ddlParser) parseCreateTableTail() error {
	if err := parser.parseIfNotExists(); err != nil {
		return err
	}
	if _, err := parser.identifier("table name"); err != nil {
		return err
	}
	if err := parser.expectSymbol("("); err != nil {
		return err
	}
	seenColumns := make(map[string]struct{})
	items := 0
	for {
		if parser.acceptKeyword("CONSTRAINT") {
			if _, err := parser.identifier("constraint name"); err != nil {
				return err
			}
			if !parser.acceptKeyword("UNIQUE") {
				return parser.errorAtCurrent("only UNIQUE table constraints are allowed")
			}
			if err := parser.parseColumnList(); err != nil {
				return err
			}
		} else if parser.acceptKeyword("UNIQUE") {
			if err := parser.parseColumnList(); err != nil {
				return err
			}
		} else {
			column, err := parser.identifier("column name")
			if err != nil {
				return err
			}
			if _, exists := seenColumns[column]; exists {
				return parser.errorAtPrevious("duplicate column name")
			}
			seenColumns[column] = struct{}{}
			if err := parser.parseColumnType(); err != nil {
				return err
			}
			if err := parser.parseColumnAttributes(); err != nil {
				return err
			}
		}
		items++
		if parser.acceptSymbol(")") {
			break
		}
		if err := parser.expectSymbol(","); err != nil {
			return err
		}
	}
	if items == 0 {
		return parser.errorAtPrevious("table must declare at least one column")
	}
	return nil
}

func (parser *ddlParser) parseColumnType() error {
	typeName, err := parser.identifier("column type")
	if err != nil {
		return err
	}
	switch strings.ToLower(typeName) {
	case "uuid", "text", "bigint", "integer", "smallint", "boolean", "timestamptz", "jsonb", "bytea":
		return nil
	default:
		return parser.errorAtPrevious("column type is outside the whitelist")
	}
}

func (parser *ddlParser) parseColumnAttributes() error {
	seenNotNull := false
	seenUnique := false
	seenDefault := false
	for parser.index < len(parser.tokens) {
		if parser.acceptKeyword("NOT") {
			if !parser.acceptKeyword("NULL") {
				return parser.errorAtCurrent("NOT must be followed by NULL")
			}
			if seenNotNull {
				return parser.errorAtPrevious("duplicate NOT NULL attribute")
			}
			seenNotNull = true
			continue
		}
		if parser.acceptKeyword("UNIQUE") {
			if seenUnique {
				return parser.errorAtPrevious("duplicate UNIQUE attribute")
			}
			seenUnique = true
			continue
		}
		if parser.acceptKeyword("DEFAULT") {
			if seenDefault {
				return parser.errorAtPrevious("duplicate DEFAULT attribute")
			}
			if err := parser.parseDefault(); err != nil {
				return err
			}
			seenDefault = true
			continue
		}
		return nil
	}
	return nil
}

func (parser *ddlParser) parseDefault() error {
	if parser.index >= len(parser.tokens) {
		return parser.errorAtCurrent("DEFAULT requires a whitelisted value")
	}
	token := parser.tokens[parser.index]
	if token.kind == ddlString || token.kind == ddlNumber {
		parser.index++
		return nil
	}
	if token.kind != ddlIdentifier {
		return parser.errorAtCurrent("DEFAULT requires a literal or an approved function")
	}
	if parser.acceptKeyword("TRUE") || parser.acceptKeyword("FALSE") || parser.acceptKeyword("NULL") {
		return nil
	}
	if parser.acceptKeyword("NOW") {
		if err := parser.expectSymbol("("); err != nil {
			return err
		}
		return parser.expectSymbol(")")
	}
	if parser.acceptKeyword("NEXTVAL") {
		if err := parser.expectSymbol("("); err != nil {
			return err
		}
		sequence, err := parser.stringLiteral("sequence name")
		if err != nil {
			return err
		}
		if !isDDLIdentifier(sequence) {
			return parser.errorAtPrevious("nextval sequence name must be a simple identifier")
		}
		return parser.expectSymbol(")")
	}
	return parser.errorAtCurrent("DEFAULT expression is outside the whitelist")
}

func (parser *ddlParser) parseColumnList() error {
	if err := parser.expectSymbol("("); err != nil {
		return err
	}
	seen := make(map[string]struct{})
	for {
		column, err := parser.identifier("UNIQUE column")
		if err != nil {
			return err
		}
		if _, exists := seen[column]; exists {
			return parser.errorAtPrevious("duplicate column in UNIQUE constraint")
		}
		seen[column] = struct{}{}
		if parser.acceptSymbol(")") {
			return nil
		}
		if err := parser.expectSymbol(","); err != nil {
			return err
		}
	}
}

func (parser *ddlParser) parseIndexTail() error {
	if err := parser.parseIfNotExists(); err != nil {
		return err
	}
	if _, err := parser.identifier("index name"); err != nil {
		return err
	}
	if !parser.acceptKeyword("ON") {
		return parser.errorAtCurrent("INDEX must include ON and a table name")
	}
	if _, err := parser.identifier("index table name"); err != nil {
		return err
	}
	return parser.parseColumnList()
}

func (parser *ddlParser) parseDrop() error {
	if !parser.acceptKeyword("DROP") {
		return parser.errorAtCurrent("only DROP TABLE, DROP INDEX, and DROP SEQUENCE are allowed in rollback DDL")
	}
	if !parser.acceptKeyword("TABLE") && !parser.acceptKeyword("INDEX") && !parser.acceptKeyword("SEQUENCE") {
		return parser.errorAtCurrent("DROP construct is outside the rollback whitelist")
	}
	if parser.acceptKeyword("IF") {
		if !parser.acceptKeyword("EXISTS") {
			return parser.errorAtCurrent("IF in DROP must be followed by EXISTS")
		}
	}
	if _, err := parser.identifier("DROP object name"); err != nil {
		return err
	}
	return nil
}

func (parser *ddlParser) parseIfNotExists() error {
	if !parser.acceptKeyword("IF") {
		return nil
	}
	if !parser.acceptKeyword("NOT") || !parser.acceptKeyword("EXISTS") {
		return parser.errorAtCurrent("IF in CREATE must be followed by NOT EXISTS")
	}
	return nil
}

func (parser *ddlParser) identifier(label string) (string, error) {
	if parser.index >= len(parser.tokens) || parser.tokens[parser.index].kind != ddlIdentifier {
		return "", parser.errorAtCurrent("expected " + label)
	}
	value := strings.ToLower(parser.tokens[parser.index].text)
	parser.index++
	return value, nil
}

func (parser *ddlParser) stringLiteral(label string) (string, error) {
	if parser.index >= len(parser.tokens) || parser.tokens[parser.index].kind != ddlString {
		return "", parser.errorAtCurrent("expected string literal for " + label)
	}
	value := parser.tokens[parser.index].text
	parser.index++
	return value, nil
}

func (parser *ddlParser) acceptKeyword(keyword string) bool {
	if parser.index >= len(parser.tokens) || parser.tokens[parser.index].kind != ddlIdentifier {
		return false
	}
	if !strings.EqualFold(parser.tokens[parser.index].text, keyword) {
		return false
	}
	parser.index++
	return true
}

func (parser *ddlParser) acceptSymbol(symbol string) bool {
	if parser.index >= len(parser.tokens) || parser.tokens[parser.index].kind != ddlSymbol || parser.tokens[parser.index].text != symbol {
		return false
	}
	parser.index++
	return true
}

func (parser *ddlParser) expectSymbol(symbol string) error {
	if parser.acceptSymbol(symbol) {
		return nil
	}
	return parser.errorAtCurrent("expected " + strconv.Quote(symbol))
}

func (parser *ddlParser) errorAtCurrent(message string) error {
	if parser.index >= len(parser.tokens) {
		return fmt.Errorf("DDL byte %d: %s", len(parser.source), message)
	}
	token := parser.tokens[parser.index]
	return fmt.Errorf("DDL byte %d near %q: %s", token.start, token.text, message)
}

func (parser *ddlParser) errorAtPrevious(message string) error {
	if parser.index == 0 {
		return fmt.Errorf("DDL byte 0: %s", message)
	}
	token := parser.tokens[parser.index-1]
	return fmt.Errorf("DDL byte %d near %q: %s", token.start, token.text, message)
}

func isDDLIdentifier(value string) bool {
	if value == "" || !isDDLIdentifierStart(value[0]) {
		return false
	}
	for index := 1; index < len(value); index++ {
		if !isDDLIdentifierPart(value[index]) {
			return false
		}
	}
	return true
}

func isDDLIdentifierStart(value byte) bool {
	return value == '_' || value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z'
}

func isDDLIdentifierPart(value byte) bool {
	return isDDLIdentifierStart(value) || value >= '0' && value <= '9'
}
