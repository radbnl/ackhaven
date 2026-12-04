package admin

// The Docker build supplies a short fingerprint of its source inputs even
// when Portainer checks out the project without the Git directory.
const version = "0.2.1"

var buildID string
