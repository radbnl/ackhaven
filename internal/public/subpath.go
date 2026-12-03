package public

import "relay/internal/forward"

// ValidSubPath applies the same path rules at intake and on stored deliveries.
func ValidSubPath(raw string) bool { return forward.ValidSubPath(raw) }
