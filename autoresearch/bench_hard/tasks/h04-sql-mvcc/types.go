// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqlmvcc

import (
	"errors"
	"fmt"
	"strings"
)

var (
	ErrSyntax   = errors.New("sqlmvcc: syntax error")
	ErrConflict = errors.New("sqlmvcc: write-write conflict")
	ErrNotFound = errors.New("sqlmvcc: not found")
	ErrExists   = errors.New("sqlmvcc: already exists")
	ErrType     = errors.New("sqlmvcc: type error")
	ErrTxClosed = errors.New("sqlmvcc: transaction closed")
)

type ValueKind int

const (
	KindNull ValueKind = iota
	KindInt
	KindFloat
	KindText
	KindBool
)

// Value represents a single SQL scalar value.
type Value struct {
	Kind  ValueKind
	Int   int64
	Float float64
	Text  string
	Bool  bool
}

func NullVal() Value            { return Value{Kind: KindNull} }
func IntVal(v int64) Value      { return Value{Kind: KindInt, Int: v} }
func FloatVal(v float64) Value  { return Value{Kind: KindFloat, Float: v} }
func TextVal(v string) Value    { return Value{Kind: KindText, Text: v} }
func BoolVal(v bool) Value      { return Value{Kind: KindBool, Bool: v} }
func (v Value) IsNull() bool    { return v.Kind == KindNull }

func (v Value) String() string {
	switch v.Kind {
	case KindNull:
		return "NULL"
	case KindInt:
		return fmt.Sprintf("%d", v.Int)
	case KindFloat:
		return fmt.Sprintf("%g", v.Float)
	case KindText:
		return v.Text
	case KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	default:
		return ""
	}
}

// CompareValues compares two non-null values. NULL sorts before non-NULL here for indexing/ORDER BY.
// Numeric int/float values compare numerically.
func CompareValues(a, b Value) int {
	if a.Kind == KindNull && b.Kind == KindNull {
		return 0
	}
	if a.Kind == KindNull {
		return -1
	}
	if b.Kind == KindNull {
		return 1
	}
	if (a.Kind == KindInt || a.Kind == KindFloat) && (b.Kind == KindInt || b.Kind == KindFloat) {
		af, bf := a.Float, b.Float
		if a.Kind == KindInt {
			af = float64(a.Int)
		}
		if b.Kind == KindInt {
			bf = float64(b.Int)
		}
		if a.Kind == KindInt && b.Kind == KindInt {
			switch {
			case a.Int < b.Int:
				return -1
			case a.Int > b.Int:
				return 1
			default:
				return 0
			}
		}
		switch {
		case af < bf:
			return -1
		case af > bf:
			return 1
		default:
			return 0
		}
	}
	if a.Kind == KindText && b.Kind == KindText {
		return strings.Compare(a.Text, b.Text)
	}
	if a.Kind == KindBool && b.Kind == KindBool {
		if a.Bool == b.Bool {
			return 0
		}
		if !a.Bool {
			return -1
		}
		return 1
	}
	if a.Kind < b.Kind {
		return -1
	}
	return 1
}

type ColumnDef struct {
	Name       string
	Kind       ValueKind
	PrimaryKey bool
}

type Row []Value

// Result holds the outcome of executing a SQL statement.
type Result struct {
	Columns      []string
	Rows         []Row
	RowsAffected int64
}
