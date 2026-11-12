package license

import (
	"crypto/rand"
	"encoding/hex"
)

// Instance identifies this process to the masters' node quota: volume
// servers and filers report it when they register, and a master admits one
// running instance per address (plan 8.23 item H2). It is random per
// process, so a restarted node is a new instance.
var Instance = newInstance()

func newInstance() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic("license: no randomness for the process instance: " + err.Error())
	}
	return hex.EncodeToString(b)
}
