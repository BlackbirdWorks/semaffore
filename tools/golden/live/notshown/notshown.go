// Package notshown takes out of a recorded answer of semaphore the members that this relay does not show.
package notshown

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"slices"
)

// Member is the name of a member of an answer.
type Member string

// LastPass is the time of the last pass of the flag sources: not shown by this relay.
const LastPass Member = "lastPass"

// members is every member that is taken out, at any depth.
func members() []Member {
	return []Member{LastPass}
}

// Drop is doc, compact and in its order, without the members that this relay does not show. dropped tells whether doc
// held one.
func Drop(doc jsontext.Value) (kept jsontext.Value, dropped bool, err error) {
	var out bytes.Buffer

	in := jsontext.NewDecoder(bytes.NewReader(doc))
	enc := jsontext.NewEncoder(&out)

	for {
		token, readErr := in.ReadToken()
		if errors.Is(readErr, io.EOF) {
			return bytes.TrimSpace(out.Bytes()), dropped, nil
		}

		if readErr != nil {
			return nil, false, readErr
		}

		if isName(in) && slices.Contains(members(), Member(token.String())) {
			dropped = true
			err = in.SkipValue()
		} else {
			err = enc.WriteToken(token)
		}

		if err != nil {
			return nil, false, err
		}
	}
}

// isName tells whether the token that in read last is the name of a member.
func isName(in *jsontext.Decoder) bool {
	kind, length := in.StackIndex(in.StackDepth())

	return kind == jsontext.KindBeginObject && length%2 == 1
}
