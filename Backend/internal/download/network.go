package download

import (
	"errors"
	"net/netip"
	"syscall"
)

var ErrNonPublicAddress = errors.New("public-only mode requires a public IP address")

// These special-use ranges can pass IsGlobalUnicast and IsPrivate checks.
// See the IANA IPv4 and IPv6 special-purpose address registries.
var restrictedNetworks = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

var publicIPv6 = netip.MustParsePrefix("2000::/3")

// CheckPublicAddress is a net.Dialer.Control hook. It checks each resolved
// address before connect, including addresses selected for redirected requests.
func CheckPublicAddress(_ string, address string, _ syscall.RawConn) error {
	target, err := netip.ParseAddrPort(address)
	if err != nil || !isPublicAddress(target.Addr()) {
		return failure(KindValidation, "check download address", ErrNonPublicAddress)
	}
	return nil
}

func isPublicAddress(ip netip.Addr) bool {
	if ip.Zone() != "" {
		return false
	}
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || (ip.Is6() && !publicIPv6.Contains(ip)) {
		return false
	}
	for _, network := range restrictedNetworks {
		if network.Contains(ip) {
			return false
		}
	}
	return true
}
