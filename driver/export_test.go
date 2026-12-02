package driver

// OnlyOf is the stages r puts on the wire (nil ⇒ the full run), for the external tests.
func OnlyOf(r *NodeRunner) *OnlyParams { return r.only }
