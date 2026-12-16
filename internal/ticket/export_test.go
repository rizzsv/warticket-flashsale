package ticket

// SetCodeGenerator replaces the Issuer's code generator (tests only).
func SetCodeGenerator(i *Issuer, f func() (string, error)) { i.newCode = f }
