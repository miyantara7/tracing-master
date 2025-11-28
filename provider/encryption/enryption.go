package encryption

import (
	"github.com/miyantara7/utils-master/crypto/encrypt"
	"github.com/miyantara7/utils-master/crypto/hash"

	"github.com/miyantara7/tracing-master/interfaces"
)

type Encryption struct {
	key []byte
}

func NewDefault(key string) interfaces.EncryptionProvider {
	return &Encryption{key: []byte(hash.CreateSmallHash(16, key))}
}

func (c *Encryption) Encrypt(data []byte) (meta string, res []byte, err error) {
	res, err = encrypt.AESGCMEncrypt(c.key, data)
	return "default,env", res, err
}

func (c *Encryption) Decrypt(meta string, data []byte) (res []byte, err error) {
	return encrypt.AESGCMDecrypt(c.key, data)
}
