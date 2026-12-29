package download

import (
	"errors"
	"net"
	"testing"
)

func TestCheckPublicAddress(t *testing.T) {
	for _, address := range []string{
		"0.0.0.0", "0.1.2.3", "10.0.0.1", "100.64.0.1", "127.0.0.2",
		"169.254.169.254", "172.31.255.255", "192.168.1.10", "192.0.2.1",
		"198.19.0.1", "198.51.100.1", "203.0.113.1", "224.0.0.1", "240.0.0.1",
		"::", "::1", "::ffff:127.0.0.1", "::ffff:10.0.0.1", "fd00::1",
		"fe80::1%en0", "ff02::1", "2001:db8::1", "2002::1", "64:ff9b::a00:1",
		"not-an-ip",
	} {
		err := CheckPublicAddress("tcp", net.JoinHostPort(address, "80"), nil)
		if !errors.Is(err, ErrNonPublicAddress) || IsRetryable(err) {
			t.Errorf("address %q: expected permanent rejection, got %v", address, err)
		}
	}
	for _, address := range []string{"8.8.8.8", "100.128.0.1", "172.32.0.1", "::ffff:8.8.8.8", "2606:4700:4700::1111"} {
		if err := CheckPublicAddress("tcp", net.JoinHostPort(address, "443"), nil); err != nil {
			t.Errorf("public address %q rejected: %v", address, err)
		}
	}
}
