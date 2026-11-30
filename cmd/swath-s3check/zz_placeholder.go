package main

import "io"

func explainCheck(w io.Writer, c check) { io.WriteString(w, c.id+": "+c.rule+"\n") }
