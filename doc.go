// Package flow is a read only client for the QuantStratum Flow data API, version 1.
//
// Times are UTC milliseconds and a window is [from, to). Without From or To the service uses its
// default and the answer says the window. A market key keeps its case: ETH, xyz:NVDA,
// spot:HYPE-USDC. A pointer that is nil is a null of the service, never a zero.
//
// Stream follows live trades and books. The other operations read what Flow recorded.
package flow

// Version is the version of this module.
const Version = "0.2.0"
