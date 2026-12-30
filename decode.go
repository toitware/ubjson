// Copyright 2010 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package ubjson

import (
	"encoding"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
)

// phasePanicMsg is used as a panic message when we end up with something that
// shouldn't happen. It can indicate a bug in the UBJSON decoder, or that
// something is editing the data slice while the decoder executes.
const phasePanicMsg = "UBJSON decoder out of sync - data changing underfoot?"

var textUnmarshalerType = reflect.TypeOf((*encoding.TextUnmarshaler)(nil)).Elem()

func Unmarshal(data []byte, v interface{}, options ...UnmarshalOption) error {
	// Check for well-formedness.
	// Avoids filling out half a data structure
	// before discovering a UBJSON syntax error.

	var d decodeState
	d.init(data)
	for _, o := range options {
		o.unmarshalApply(&d)
	}

	return d.unmarshal(v)
}

// Unmarshaler is the interface implemented by types
// that can unmarshal a UBJSON description of themselves.
// The input can be assumed to be a valid encoding of
// a UBJSON value. UnmarshalUBJSON must copy the UBJSON data
// if it wishes to retain the data after returning.
//
// By convention, to approximate the behavior of Unmarshal itself,
// Unmarshalers implement UnmarshalUBJSON([]byte("null")) as a no-op.
type Unmarshaler interface {
	UnmarshalUBJSON([]byte) error
}

// An UnmarshalTypeError describes a UBJSON value that was
// not appropriate for a value of a specific Go type.
type UnmarshalTypeError struct {
	Value  string       // description of UBJSON value - "bool", "array", "number -5"
	Type   reflect.Type // type of Go value it could not be assigned to
	Offset int64        // error occurred after reading Offset bytes
	Struct string       // name of the struct type containing the field
	Field  string       // the full path from root node to the field
}

func (e *UnmarshalTypeError) Error() string {
	if e.Struct != "" || e.Field != "" {
		return "ubjson: cannot unmarshal " + e.Value + " into Go struct field " + e.Struct + "." + e.Field + " of type " + e.Type.String()
	}
	return "ubjson: cannot unmarshal " + e.Value + " into Go value of type " + e.Type.String()
}

// An InvalidUnmarshalError describes an invalid argument passed to Unmarshal.
// (The argument to Unmarshal must be a non-nil pointer.)
type InvalidUnmarshalError struct {
	Type reflect.Type
}

func (e *InvalidUnmarshalError) Error() string {
	if e.Type == nil {
		return "ubjson: Unmarshal(nil)"
	}

	if e.Type.Kind() != reflect.Ptr {
		return "ubjson: Unmarshal(non-pointer " + e.Type.String() + ")"
	}
	return "ubjson: Unmarshal(nil " + e.Type.String() + ")"
}

// A SyntaxError is a description of a UBJSON syntax error.
type SyntaxError struct {
	msg    string // description of error
	Offset int64  // error occurred after reading Offset bytes
}

func (e *SyntaxError) Error() string { return e.msg }

const (
	markerNullLiteral    = 'Z'
	markerTrueLiteral    = 'T'
	markerFalseLiteral   = 'F'
	markerInt8Literal    = 'i'
	markerUint8Literal   = 'U'
	markerInt16Literal   = 'I'
	markerInt32Literal   = 'l'
	markerInt64Literal   = 'L'
	markerStringLiteral  = 'S'
	markerFloat32Literal = 'd'
	markerFloat64Literal = 'D'
	markerObjectBegin    = '{'
	markerObjectEnd      = '}'
	markerArrayBegin     = '['
	markerArrayEnd       = ']'
	markerType           = '$'
	markerCount          = '#'
)

// decodeState represents the state while decoding a UBJSON value.
type decodeState struct {
	data         []byte
	off          int      // next read offset in data
	errorContext struct { // provides context for type errors
		Struct     reflect.Type
		FieldStack []string
	}
	savedError            error
	useNumber             bool
	disallowUnknownFields bool
	tagName               string
}

// readIndex returns the position of the last byte read.
func (d *decodeState) readIndex() int {
	return d.off - 1
}

func (d *decodeState) unmarshal(v interface{}) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Ptr || rv.IsNil() {
		return &InvalidUnmarshalError{reflect.TypeOf(v)}
	}

	// We decode rv not rv.Elem because the Unmarshaler interface
	// test must be applied at the top level of the value.
	err := d.value(d.scanNext(), rv)
	if err != nil {
		return d.addErrorContext(err)
	}
	return d.savedError
}

// TODO: Remove!
// A Number represents a UBJSON number literal.
type Number string

func (d *decodeState) init(data []byte) *decodeState {
	d.data = data
	d.off = 0
	d.savedError = nil
	d.errorContext.Struct = nil
	d.tagName = "ubjson"
	// Reuse the allocated space for the FieldStack slice.
	d.errorContext.FieldStack = d.errorContext.FieldStack[:0]
	return d
}

// saveError saves the first err it is called with,
// for reporting at the end of the unmarshal.
func (d *decodeState) saveError(err error) {
	if d.savedError == nil {
		d.savedError = d.addErrorContext(err)
	}
}

// addErrorContext returns a new error enhanced with information from d.errorContext
func (d *decodeState) addErrorContext(err error) error {
	if d.errorContext.Struct != nil || len(d.errorContext.FieldStack) > 0 {
		switch err := err.(type) {
		case *UnmarshalTypeError:
			err.Struct = d.errorContext.Struct.Name()
			err.Field = strings.Join(d.errorContext.FieldStack, ".")
			return err
		}
	}
	return err
}

// value consumes a UBJSON value from d.data[d.off-1:], decoding into v, and
// reads the following byte ahead. If v is invalid, the value is discarded.
// The first byte of the value has been read already.
func (d *decodeState) value(marker byte, v reflect.Value) error {
	switch marker {
	default:
		start := d.off

		if err := d.skipLiteral(marker); err != nil {
			return err
		}

		if v.IsValid() {
			if err := d.literalStore(marker, d.data[start:d.off], v); err != nil {
				return err
			}
		}

	case markerObjectBegin:
		if v.IsValid() {
			if err := d.object(v); err != nil {
				return err
			}
		} else {
			return d.skipAtMarker(marker)
		}

	case markerArrayBegin:
		if v.IsValid() {
			if err := d.array(v); err != nil {
				return err
			}
		} else {
			return d.skipAtMarker(marker)
		}
	}

	return nil
}

func (d *decodeState) skipAtMarker(marker byte) error {
	switch marker {
	default:
		return d.skipLiteral(marker)

	case markerObjectBegin:
		_, err := d.objectInterface()
		return err

	case markerArrayBegin:
		_, err := d.arrayInterface()
		return err
	}
}

const (
	maxInt                = int(^uint(0) >> 1)
	maxZeroByteArrayCount = 1 << 20
	maxZeroBytePrealloc   = 1024
)

func isZeroByteMarker(marker byte) bool {
	return marker == markerNullLiteral || marker == markerTrueLiteral || marker == markerFalseLiteral
}

func fixedTypeSize(marker byte) int {
	switch marker {
	case markerInt8Literal, markerUint8Literal:
		return 1
	case markerInt16Literal:
		return 2
	case markerInt32Literal, markerFloat32Literal:
		return 4
	case markerInt64Literal, markerFloat64Literal:
		return 8
	default:
		return 0
	}
}

func (d *decodeState) validateArrayCount(typeMarker byte, count int) (int, error) {
	if count < 0 {
		return 0, &SyntaxError{"invalid negative UBJSON array count", int64(d.readIndex())}
	}
	if isZeroByteMarker(typeMarker) {
		if count > maxZeroByteArrayCount {
			return 0, &SyntaxError{"UBJSON array count exceeds maximum for zero-byte element type", int64(d.readIndex())}
		}
		if count > maxZeroBytePrealloc {
			return maxZeroBytePrealloc, nil
		}
		return count, nil
	}
	remaining := len(d.data) - d.off
	if remaining < 0 {
		remaining = 0
	}
	elemSize := fixedTypeSize(typeMarker)
	if elemSize == 0 {
		elemSize = 1
	}
	if count > remaining/elemSize {
		return 0, &SyntaxError{"unexpected end of UBJSON input", int64(len(d.data))}
	}
	return count, nil
}

func (d *decodeState) skipLiteral(marker byte) error {
	switch marker {
	default:
		return d.syntaxError(marker, "looking for beginning of value")

	case markerNullLiteral:
	case markerTrueLiteral:
	case markerFalseLiteral:

	case markerInt8Literal, markerUint8Literal:
		d.off++
	case markerInt16Literal:
		d.off += 2
	case markerInt32Literal:
		d.off += 4
	case markerInt64Literal:
		d.off += 8
	case markerFloat32Literal:
		d.off += 4
	case markerFloat64Literal:
		d.off += 8
	case markerStringLiteral:
		length, err := d.readLength()
		if err != nil {
			return err
		}
		if length > len(d.data)-d.off {
			return &SyntaxError{"unexpected end of UBJSON input", int64(len(d.data))}
		}

		d.off += length
	}

	return d.eof()
}

func (d *decodeState) readLength() (int, error) {
	marker := d.scanNext()

	switch marker {
	case markerInt8Literal, markerUint8Literal, markerInt16Literal, markerInt32Literal, markerInt64Literal:
		start := d.off
		if err := d.skipLiteral(marker); err != nil {
			return 0, err
		}
		v, _ := extractNumber(marker, d.data[start:d.off])
		if v < 0 || v > int64(maxInt) {
			return 0, &SyntaxError{"invalid UBJSON length", int64(d.readIndex())}
		}
		return int(v), nil
	}

	return 0, d.syntaxError(marker, "expected string length")
}

func (d *decodeState) isMarker(marker byte) bool {
	if d.off < len(d.data) && d.data[d.off] == marker {
		d.off++
		return true
	}

	return false
}

func (d *decodeState) eof() error {
	if d.off > len(d.data) {
		return &SyntaxError{"unexpected end of UBJSON input", int64(d.off)}
	}

	return nil
}

func (d *decodeState) syntaxError(c byte, context string) error {
	return &SyntaxError{"invalid character " + quoteChar(c) + " " + context, int64(d.readIndex())}
}

// scanNext processes the byte at d.data[d.off].
func (d *decodeState) scanNext() byte {
	if d.off < len(d.data) {
		v := d.data[d.off]
		d.off++
		return v
	} else {
		d.off = len(d.data) + 1 // mark processed EOF with len+1
		return 0
	}
}

// array consumes an array from d.data[d.off-1:], decoding into v.
// The first byte of the array ('[') has been read already.
func (d *decodeState) array(v reflect.Value) error {
	// Check for unmarshaler.
	u, ut, pv := indirect(v, false)
	if u != nil {
		arr, err := d.readArray()
		if err != nil {
			return err
		}
		return u.UnmarshalUBJSON(arr)
	}
	if ut != nil {
		return &UnmarshalTypeError{Value: "array", Type: v.Type(), Offset: int64(d.off)}
	}
	v = pv

	// Check type of target.
	switch v.Kind() {
	case reflect.Interface:
		if v.NumMethod() == 0 {
			// Decoding into nil interface? Switch to non-reflect code.
			ai, err := d.arrayInterface()
			v.Set(reflect.ValueOf(ai))
			return err
		}
		// Otherwise it's invalid.
		fallthrough
	default:
		return &UnmarshalTypeError{Value: "array", Type: v.Type(), Offset: int64(d.off)}
	case reflect.Array, reflect.Slice:
		break
	}

	var typeMarker byte
	if d.isMarker(markerType) {
		typeMarker = d.scanNext()
	}

	count := -1
	prealloc := 0
	if d.isMarker(markerCount) {
		var err error
		if count, err = d.readLength(); err != nil {
			return err
		}
		if prealloc, err = d.validateArrayCount(typeMarker, count); err != nil {
			return err
		}
	}

	i := 0
	for {
		if count >= 0 {
			if i == count {
				break
			}
		} else if d.isMarker(markerArrayEnd) {
			break
		} else if isZeroByteMarker(typeMarker) {
			return &SyntaxError{"zero-byte typed UBJSON array requires count", int64(d.readIndex())}
		}

		// Get element of array, growing if necessary.
		if v.Kind() == reflect.Slice {
			// Grow slice if necessary
			if i >= v.Cap() {
				newcap := v.Cap() + v.Cap()/2
				if newcap < 4 {
					newcap = 4
				}
				if count >= 0 {
					if v.Cap() == 0 && prealloc > newcap {
						newcap = prealloc
					}
					if newcap > count {
						newcap = count
					}
				}
				newv := reflect.MakeSlice(v.Type(), v.Len(), newcap)
				reflect.Copy(newv, v)
				v.Set(newv)
			}
			if i >= v.Len() {
				v.SetLen(i + 1)
			}
		}

		eType := typeMarker
		if eType == 0 {
			eType = d.scanNext()
		}

		if i < v.Len() {
			// Decode into element.
			if err := d.value(eType, v.Index(i)); err != nil {
				return err
			}
		} else {
			// Ran out of fixed array: skip.
			if err := d.value(eType, reflect.Value{}); err != nil {
				return err
			}
		}

		i++
	}

	if i < v.Len() {
		if v.Kind() == reflect.Array {
			// Array. Zero the rest.
			z := reflect.Zero(v.Type().Elem())
			for ; i < v.Len(); i++ {
				v.Index(i).Set(z)
			}
		} else {
			v.SetLen(i)
		}
	}
	if i == 0 && v.Kind() == reflect.Slice {
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
	}
	return nil
}

// object consumes an object from d.data[d.off-1:], decoding into v.
// The first byte ('{') of the object has been read already.
func (d *decodeState) object(v reflect.Value) error {
	// Check for unmarshaler.
	u, ut, pv := indirect(v, false)
	if u != nil {
		obj, err := d.readObject()
		if err != nil {
			return err
		}
		return u.UnmarshalUBJSON(obj)
	}
	if ut != nil {
		return &UnmarshalTypeError{Value: "object", Type: v.Type(), Offset: int64(d.off)}
	}
	v = pv
	t := v.Type()

	// Decoding into nil interface? Switch to non-reflect code.
	if v.Kind() == reflect.Interface && v.NumMethod() == 0 {
		oi, err := d.objectInterface()
		v.Set(reflect.ValueOf(oi))
		return err
	}

	var fields structFields

	// Check type of target:
	//   struct or
	//   map[T1]T2 where T1 is string, an integer type,
	//             or an encoding.TextUnmarshaler
	switch v.Kind() {
	case reflect.Map:
		// Map key must either have string kind, have an integer kind,
		// or be an encoding.TextUnmarshaler.
		switch t.Key().Kind() {
		case reflect.String,
			reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		default:
			if !reflect.PtrTo(t.Key()).Implements(textUnmarshalerType) {
				return &UnmarshalTypeError{Value: "object", Type: t, Offset: int64(d.off)}
			}
		}
		if v.IsNil() {
			v.Set(reflect.MakeMap(t))
		}
	case reflect.Struct:
		fields = cachedTypeFields(t, d.tagName)
		// ok
	default:
		return &UnmarshalTypeError{Value: "object", Type: t, Offset: int64(d.off)}
	}

	var mapElem reflect.Value
	origErrorContext := d.errorContext

	var typeMarker byte
	if d.isMarker(markerType) {
		typeMarker = d.scanNext()
	}

	count := -1
	if d.isMarker(markerCount) {
		var err error
		if count, err = d.readLength(); err != nil {
			return err
		}
	}

	i := 0
	for {
		if count >= 0 {
			if i == count {
				break
			}
		} else if d.isMarker(markerObjectEnd) {
			break
		}

		// Read key.
		start := d.off
		if err := d.skipLiteral(markerStringLiteral); err != nil {
			return err
		}
		item := d.data[start:d.off]
		key := extractString(item)

		// Figure out field corresponding to key.
		var subv reflect.Value

		if v.Kind() == reflect.Map {
			elemType := t.Elem()
			if !mapElem.IsValid() {
				mapElem = reflect.New(elemType).Elem()
			} else {
				mapElem.Set(reflect.Zero(elemType))
			}
			subv = mapElem
		} else {
			var f *field
			if i, ok := fields.nameIndex[string(key)]; ok {
				// Found an exact name match.
				f = &fields.list[i]
			} else {
				// Fall back to the expensive case-insensitive
				// linear search.
				for i := range fields.list {
					ff := &fields.list[i]
					if ff.equalFold(ff.nameBytes, key) {
						f = ff
						break
					}
				}
			}
			if f != nil {
				subv = v
				for _, i := range f.index {
					if subv.Kind() == reflect.Ptr {
						if subv.IsNil() {
							// If a struct embeds a pointer to an unexported type,
							// it is not possible to set a newly allocated value
							// since the field is unexported.
							//
							// See https://golang.org/issue/21357
							if !subv.CanSet() {
								d.saveError(fmt.Errorf("ubjson: cannot set embedded pointer to unexported struct: %v", subv.Type().Elem()))
								// Invalidate subv to ensure d.value(subv) skips over
								// the UBJSON value without assigning it to subv.
								subv = reflect.Value{}
								break
							}
							subv.Set(reflect.New(subv.Type().Elem()))
						}
						subv = subv.Elem()
					}
					subv = subv.Field(i)
				}
				d.errorContext.FieldStack = append(d.errorContext.FieldStack, f.name)
				d.errorContext.Struct = t
			} else if d.disallowUnknownFields {
				d.saveError(fmt.Errorf("ubjson: unknown field %q", key))
			}
		}

		eType := typeMarker
		if eType == 0 {
			eType = d.scanNext()
		}

		if err := d.value(eType, subv); err != nil {
			return err
		}

		// Write value back to map;
		// if using struct, subv points into struct already.
		if v.Kind() == reflect.Map {
			kt := t.Key()
			var kv reflect.Value
			switch {
			case kt.Kind() == reflect.String:
				kv = reflect.ValueOf(key).Convert(kt)
			case reflect.PtrTo(kt).Implements(textUnmarshalerType):
				kv = reflect.New(kt)
				// TODO: Not right
				if err := d.literalStore(d.scanNext(), item, kv); err != nil {
					return err
				}
				kv = kv.Elem()
			default:
				switch kt.Kind() {
				case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
					s := string(key)
					n, err := strconv.ParseInt(s, 10, 64)
					if err != nil || reflect.Zero(kt).OverflowInt(n) {
						d.saveError(&UnmarshalTypeError{Value: "number " + s, Type: kt, Offset: int64(start + 1)})
						break
					}
					kv = reflect.ValueOf(n).Convert(kt)
				case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
					s := string(key)
					n, err := strconv.ParseUint(s, 10, 64)
					if err != nil || reflect.Zero(kt).OverflowUint(n) {
						d.saveError(&UnmarshalTypeError{Value: "number " + s, Type: kt, Offset: int64(start + 1)})
						break
					}
					kv = reflect.ValueOf(n).Convert(kt)
				default:
					panic("ubjson: Unexpected key type") // should never occur
				}
			}
			if kv.IsValid() {
				v.SetMapIndex(kv, subv)
			}
		}

		// Next token must be , or }.

		// Reset errorContext to its original state.
		// Keep the same underlying array for FieldStack, to reuse the
		// space and avoid unnecessary allocs.
		d.errorContext.FieldStack = d.errorContext.FieldStack[:len(origErrorContext.FieldStack)]
		d.errorContext.Struct = origErrorContext.Struct

		i++
	}

	return nil
}

var jsonNumberType = reflect.TypeOf(json.Number(""))

func (d *decodeState) literalStore(marker byte, item []byte, v reflect.Value) error {
	// Check for unmarshaler.
	if marker == 0 {
		//Empty string given
		d.saveError(fmt.Errorf("ubjson: invalid use of ,string struct tag, trying to unmarshal %q into %v", item, v.Type()))
		return nil
	}
	u, ut, pv := indirect(v, marker == markerNullLiteral)
	if u != nil {
		return u.UnmarshalUBJSON(item)
	}

	if ut != nil {
		if item[0] != '"' {
			val := "number"
			switch item[0] {
			case 'n':
				val = "null"
			case 't', 'f':
				val = "bool"
			}
			d.saveError(&UnmarshalTypeError{Value: val, Type: v.Type(), Offset: int64(d.readIndex())})
			return nil
		}

		return fmt.Errorf("unmarhsal text??")
		// TODO: Makes sense???
		// return ut.UnmarshalText(s)
	}

	v = pv

	switch marker {
	case markerNullLiteral: // null
		switch v.Kind() {
		case reflect.Interface, reflect.Ptr, reflect.Map, reflect.Slice:
			v.Set(reflect.Zero(v.Type()))
			// otherwise, ignore null for primitives/string
		}
	case markerTrueLiteral, markerFalseLiteral:
		value := marker == markerTrueLiteral
		switch v.Kind() {
		default:
			d.saveError(&UnmarshalTypeError{Value: "bool", Type: v.Type(), Offset: int64(d.readIndex())})
		case reflect.Bool:
			v.SetBool(value)
		case reflect.Interface:
			if v.NumMethod() == 0 {
				v.Set(reflect.ValueOf(value))
			} else {
				d.saveError(&UnmarshalTypeError{Value: "bool", Type: v.Type(), Offset: int64(d.readIndex())})
			}
		}
	case markerInt8Literal, markerUint8Literal, markerInt16Literal, markerInt32Literal, markerInt64Literal:
		n, _ := extractNumber(marker, item)
		switch v.Kind() {
		default:
			d.saveError(&UnmarshalTypeError{Value: "number", Type: v.Type(), Offset: int64(d.readIndex())})
		case reflect.Interface:
			if v.NumMethod() != 0 {
				d.saveError(&UnmarshalTypeError{Value: "number", Type: v.Type(), Offset: int64(d.readIndex())})
				break
			}
			v.Set(reflect.ValueOf(n))

		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			if v.OverflowInt(n) {
				d.saveError(&UnmarshalTypeError{Value: "number " + strconv.FormatInt(n, 10), Type: v.Type(), Offset: int64(d.readIndex())})
				break
			}
			v.SetInt(n)

		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			u := uint64(n)
			if v.OverflowUint(u) {
				d.saveError(&UnmarshalTypeError{Value: "number " + strconv.FormatUint(u, 10), Type: v.Type(), Offset: int64(d.readIndex())})
				break
			}
			v.SetUint(u)
			/*
				case reflect.Float32, reflect.Float64:
					n, err := strconv.ParseFloat(s, v.Type().Bits())
					if err != nil || v.OverflowFloat(n) {
						d.saveError(&UnmarshalTypeError{Value: "number " + s, Type: v.Type(), Offset: int64(d.readIndex())})
						break
					}
					v.SetFloat(n)
			*/
		}

	case markerFloat64Literal, markerFloat32Literal:
		f := extractFloat(marker, item)
		switch v.Kind() {
		default:
			d.saveError(&UnmarshalTypeError{Value: "float " + strconv.FormatFloat(f, 'E', -1, 64), Type: v.Type(), Offset: int64(d.readIndex())})
			break
		case reflect.Float64, reflect.Float32:
			if v.OverflowFloat(f) {
				d.saveError(&UnmarshalTypeError{Value: "float " + strconv.FormatFloat(f, 'E', -1, 64), Type: v.Type(), Offset: int64(d.readIndex())})
				break
			}
			v.SetFloat(f)
		case reflect.Interface:
			if v.NumMethod() != 0 {
				d.saveError(&UnmarshalTypeError{Value: "number", Type: v.Type(), Offset: int64(d.readIndex())})
				break
			}
			v.Set(reflect.ValueOf(f))
		}
	case markerStringLiteral:
		s := extractString(item)

		switch v.Kind() {
		default:
			d.saveError(&UnmarshalTypeError{Value: "string", Type: v.Type(), Offset: int64(d.readIndex())})
		case reflect.Slice:
			if v.Type().Elem().Kind() != reflect.Uint8 {
				d.saveError(&UnmarshalTypeError{Value: "string", Type: v.Type(), Offset: int64(d.readIndex())})
				break
			}
			// TODO: Copy?
			v.SetBytes(s)
		case reflect.String:
			/*
				if v.Type() == numberType && !isValidNumber(string(s)) {
					return fmt.Errorf("ubjson: invalid number literal, trying to unmarshal %q into Number", item)
				}
			*/
			v.SetString(string(s))
		case reflect.Interface:
			if v.NumMethod() == 0 {
				v.Set(reflect.ValueOf(string(s)))
			} else {
				d.saveError(&UnmarshalTypeError{Value: "string", Type: v.Type(), Offset: int64(d.readIndex())})
			}
		}

	default:
		panic(phasePanicMsg)
	}
	return nil
}

// indirect walks down v allocating pointers as needed,
// until it gets to a non-pointer.
// If it encounters an Unmarshaler, indirect stops and returns that.
// If decodingNull is true, indirect stops at the first settable pointer so it
// can be set to nil.
func indirect(v reflect.Value, decodingNull bool) (Unmarshaler, encoding.TextUnmarshaler, reflect.Value) {
	// Issue #24153 indicates that it is generally not a guaranteed property
	// that you may round-trip a reflect.Value by calling Value.Addr().Elem()
	// and expect the value to still be settable for values derived from
	// unexported embedded struct fields.
	//
	// The logic below effectively does this when it first addresses the value
	// (to satisfy possible pointer methods) and continues to dereference
	// subsequent pointers as necessary.
	//
	// After the first round-trip, we set v back to the original value to
	// preserve the original RW flags contained in reflect.Value.
	v0 := v
	haveAddr := false

	// If v is a named type and is addressable,
	// start with its address, so that if the type has pointer methods,
	// we find them.
	if v.Kind() != reflect.Ptr && v.Type().Name() != "" && v.CanAddr() {
		haveAddr = true
		v = v.Addr()
	}
	for {
		// Load value from interface, but only if the result will be
		// usefully addressable.
		if v.Kind() == reflect.Interface && !v.IsNil() {
			e := v.Elem()
			if e.Kind() == reflect.Ptr && !e.IsNil() && (!decodingNull || e.Elem().Kind() == reflect.Ptr) {
				haveAddr = false
				v = e
				continue
			}
		}

		if v.Kind() != reflect.Ptr {
			break
		}

		if decodingNull && v.CanSet() {
			break
		}

		// Prevent infinite loop if v is an interface pointing to its own address:
		//     var v interface{}
		//     v = &v
		if v.Elem().Kind() == reflect.Interface && v.Elem().Elem() == v {
			v = v.Elem()
			break
		}
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		if v.Type().NumMethod() > 0 && v.CanInterface() {
			if u, ok := v.Interface().(Unmarshaler); ok {
				return u, nil, reflect.Value{}
			}
			if !decodingNull {
				if u, ok := v.Interface().(encoding.TextUnmarshaler); ok {
					return nil, u, reflect.Value{}
				}
			}
		}

		if haveAddr {
			v = v0 // restore original value after round-trip Value.Addr().Elem()
			haveAddr = false
		} else {
			v = v.Elem()
		}
	}
	return nil, nil, v
}

// The xxxInterface routines build up a value to be stored
// in an empty interface. They are not strictly necessary,
// but they avoid the weight of reflection in this common case.

// valueInterface is like value but returns interface{}
func (d *decodeState) valueInterface(marker byte) (interface{}, error) {
	switch marker {
	case markerArrayBegin:
		return d.arrayInterface()
	case markerObjectBegin:
		return d.objectInterface()
	default:
		return d.literalInterface(marker)
	}
}

// arrayInterface is like array but returns []interface{}.
func (d *decodeState) arrayInterface() ([]interface{}, error) {
	var typeMarker byte
	if d.isMarker(markerType) {
		typeMarker = d.scanNext()
	}

	count := -1
	var v []interface{}
	if d.isMarker(markerCount) {
		var err error
		if count, err = d.readLength(); err != nil {
			return nil, err
		}
		prealloc, err := d.validateArrayCount(typeMarker, count)
		if err != nil {
			return nil, err
		}
		v = make([]interface{}, 0, prealloc)
	} else {
		v = make([]interface{}, 0)
	}

	i := 0
	for {
		if count >= 0 {
			if i == count {
				break
			}
		} else if d.isMarker(markerArrayEnd) {
			break
		} else if isZeroByteMarker(typeMarker) {
			return nil, &SyntaxError{"zero-byte typed UBJSON array requires count", int64(d.readIndex())}
		}

		eType := typeMarker
		if eType == 0 {
			eType = d.scanNext()
		}

		e, err := d.valueInterface(eType)
		if err != nil {
			return nil, err
		}

		v = append(v, e)
		i++
	}

	return v, nil
}

// objectInterface is like object but returns map[string]interface{}.
func (d *decodeState) objectInterface() (map[string]interface{}, error) {
	var typeMarker byte
	if d.isMarker(markerType) {
		typeMarker = d.scanNext()
	}

	count := -1
	if d.isMarker(markerCount) {
		var err error
		if count, err = d.readLength(); err != nil {
			return nil, err
		}
	}

	m := make(map[string]interface{})
	i := 0
	for {
		if count >= 0 {
			if i == count {
				break
			}
		} else if d.isMarker(markerObjectEnd) {
			break
		}

		// Read string key.
		start := d.off
		if err := d.skipLiteral(markerStringLiteral); err != nil {
			return nil, err
		}
		item := d.data[start:d.off]
		key := extractString(item)

		eType := typeMarker
		if eType == 0 {
			eType = d.scanNext()
		}

		// Read value.
		v, err := d.valueInterface(eType)
		if err != nil {
			return nil, err
		}

		m[string(key)] = v

		i++
	}

	return m, nil
}

// literalInterface consumes and returns a literal from d.data[d.off-1:] and
// it reads the following byte ahead. The first byte of the literal has been
// read already (that's how the caller knows it's a literal).
func (d *decodeState) literalInterface(marker byte) (interface{}, error) {
	// All bytes inside literal return scanContinue op code.
	start := d.off
	if err := d.skipLiteral(marker); err != nil {
		return nil, err
	}

	item := d.data[start:d.off]

	switch marker {
	case markerNullLiteral: // null
		return nil, nil

	case markerTrueLiteral, markerFalseLiteral: // true, false
		return marker == markerTrueLiteral, nil

	case markerStringLiteral: // string
		s := extractString(item)
		return string(s), nil

	case markerInt8Literal,
		markerUint8Literal,
		markerInt16Literal,
		markerInt32Literal,
		markerInt64Literal: // number
		n, _ := extractNumber(marker, item)
		return n, nil

	case markerFloat32Literal,
		markerFloat64Literal: // float
		return extractFloat(marker, item), nil

	default:
		return nil, d.syntaxError(marker, "looking for beginning of value")
	}
}

// extractNumber takes a marker and its corresponding number and returns the decoded number and the number of bytes
// that were read.
func extractNumber(marker byte, item []byte) (int64, int) {
	switch marker {
	case markerInt8Literal:
		return int64(int8(item[0])), 1
	case markerUint8Literal:
		return int64(item[0]), 1
	case markerInt16Literal:
		return int64(int16(binary.BigEndian.Uint16(item))), 2
	case markerInt32Literal:
		return int64(int32(binary.BigEndian.Uint32(item))), 4
	case markerInt64Literal:
		return int64(binary.BigEndian.Uint64(item)), 8
	}

	panic(phasePanicMsg)
}

// extractFloat attempts to extract the value of a given float, denoted by marker, or panics if invalid marker given.
func extractFloat(marker byte, item []byte) float64 {
	switch marker {
	case markerFloat64Literal:
		return math.Float64frombits(binary.BigEndian.Uint64(item))
	case markerFloat32Literal:
		return float64(math.Float32frombits(binary.BigEndian.Uint32(item)))
	}

	panic(phasePanicMsg)
}

func extractString(item []byte) []byte {
	_, bytes := extractNumber(item[0], item[1:])
	return item[1+bytes:]
}

// quoteChar formats c as a quoted character literal
func quoteChar(c byte) string {
	// special cases - different from quoted strings
	if c == '\'' {
		return `'\''`
	}
	if c == '"' {
		return `'"'`
	}

	// use quoted string with different quotation marks
	s := strconv.Quote(string(c))
	return "'" + s[1:len(s)-1] + "'"
}

// readObject returns a slice of bytes containing the read object. It duplicates the core logic of d.object(), but simply
// reads the bytes of the object without processing them.
func (d *decodeState) readObject() ([]byte, error) {
	objStart := d.off

	var typeMarker byte
	if d.isMarker(markerType) {
		typeMarker = d.scanNext()
	}

	count := -1
	if d.isMarker(markerCount) {
		var err error
		if count, err = d.readLength(); err != nil {
			return nil, err
		}
	}

	i := 0
	for {
		if count >= 0 && count == i {
			break
		}

		if d.isMarker(markerObjectEnd) {
			break
		}

		// Read key.
		if err := d.skipLiteral(markerStringLiteral); err != nil {
			return nil, err
		}

		eType := typeMarker
		if eType == 0 {
			eType = d.scanNext()
		}

		switch eType {
		case markerObjectBegin:
			if _, err := d.readObject(); err != nil {
				return nil, err
			}
		case markerArrayBegin:
			if _, err := d.readArray(); err != nil {
				return nil, err
			}
		default:
			if err := d.skipLiteral(eType); err != nil {
				return nil, err
			}
		}

		i++
	}
	return d.data[objStart:d.off], nil
}

// readArray returns a slice of bytes containing the read array. It duplicates the core logic of d.array(), but simply
// reads the bytes of the array without processing them. If the array is in optimised format, including both the type
// and count, and the type is of fixed length, readArray will return immediately by updating the offset.
func (d *decodeState) readArray() ([]byte, error) {
	arrStart := d.off

	var typeMarker byte
	if d.isMarker(markerType) {
		typeMarker = d.scanNext()
	}

	count := -1
	if d.isMarker(markerCount) {
		var err error
		if count, err = d.readLength(); err != nil {
			return nil, err
		}
		if _, err = d.validateArrayCount(typeMarker, count); err != nil {
			return nil, err
		}
	}

	if typeMarker != 0 && count >= 0 {
		// If the type is of fixed length, we can return early by multiplying the number of elements by the size of the type.
		if typeSize := fixedTypeSize(typeMarker); typeSize > 0 {
			if count > (len(d.data)-d.off)/typeSize {
				return nil, &SyntaxError{"unexpected end of UBJSON input", int64(len(d.data))}
			}
			d.off += typeSize * count
			return d.data[arrStart:d.off], nil
		}
	}

	i := 0
	for {
		if count >= 0 {
			if i == count {
				break
			}
		} else if d.isMarker(markerArrayEnd) {
			break
		} else if isZeroByteMarker(typeMarker) {
			return nil, &SyntaxError{"zero-byte typed UBJSON array requires count", int64(d.readIndex())}
		}

		eType := typeMarker
		if eType == 0 {
			eType = d.scanNext()
		}

		if err := d.skipLiteral(eType); err != nil {
			return nil, err
		}

		i++
	}

	return d.data[arrStart:d.off], nil
}
