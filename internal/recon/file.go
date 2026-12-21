// Package recon compares provider settlement files with Truerail's records.
package recon

import (
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/provider"
)

const (
	maxRows       = 100_000
	maxTextLength = 100
)

var ErrInvalidFile = errors.New("invalid settlement file")

var header = []string{"reference", "type", "transaction_id", "currency", "gross", "fee", "net"}

type row struct {
	line          int
	reference     string
	kind          provider.Kind
	transactionID string
	currency      money.Currency
	// gross is negative for refunds. net is what the provider paid.
	gross, fee, net int64
}

// parse rejects the whole file if any line is malformed.
func parse(content []byte) ([]row, error) {
	reader := csv.NewReader(bytes.NewReader(content))
	reader.FieldsPerRecord = len(header)
	reader.ReuseRecord = true
	first, err := reader.Read()
	if err != nil || !slices.Equal(first, header) {
		return nil, fmt.Errorf("%w: the first line must be %q", ErrInvalidFile, header)
	}
	var rows []row
	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return rows, nil
		}
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidFile, err)
		}
		line, _ := reader.FieldPos(0)
		if len(rows) == maxRows {
			return nil, fmt.Errorf("%w: more than %d rows", ErrInvalidFile, maxRows)
		}
		parsed, err := parseRow(record)
		if err != nil {
			return nil, fmt.Errorf("%w: line %d: %w", ErrInvalidFile, line, err)
		}
		parsed.line = line
		rows = append(rows, parsed)
	}
}

func parseRow(record []string) (row, error) {
	r := row{reference: record[0], kind: provider.Kind(record[1]), transactionID: record[2]}
	for _, text := range []string{r.reference, r.transactionID} {
		if len(text) > maxTextLength || !utf8.ValidString(text) || bytes.IndexByte([]byte(text), 0) >= 0 {
			return row{}, fmt.Errorf("text must be valid UTF-8 and have %d bytes at most", maxTextLength)
		}
	}
	var err error
	if r.currency, err = money.ParseCurrency(record[3]); err != nil {
		return row{}, err
	}
	for i, target := range []*int64{&r.gross, &r.fee, &r.net} {
		if *target, err = strconv.ParseInt(record[4+i], 10, 64); err != nil {
			return row{}, fmt.Errorf("%s is not a whole number", header[4+i])
		}
		if *target < -money.MaxAmount || *target > money.MaxAmount {
			return row{}, fmt.Errorf("%s is out of range", header[4+i])
		}
	}
	switch {
	case r.kind == provider.Capture && r.gross <= 0:
		return row{}, errors.New("gross must be positive for a capture")
	case r.kind == provider.Refund && r.gross >= 0:
		return row{}, errors.New("gross must be negative for a refund")
	case r.kind != provider.Capture && r.kind != provider.Refund:
		return row{}, fmt.Errorf("unknown type %q", record[1])
	case r.net != r.gross-r.fee:
		return row{}, errors.New("net must equal gross minus fee")
	}
	return r, nil
}
