package config

type Middleware func(Handler) Handler

func WrapMiddleware(mw []Middleware, handler Handler) Handler {

	for i := len(mw) - 1; i >= 0; i-- {
		h := mw[i]
		if h != nil {
			handler = h(handler)
		}
	}
	return handler
}
