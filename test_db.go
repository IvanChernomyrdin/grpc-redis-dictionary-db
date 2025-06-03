package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
)

func main() {
	login := "chernomyrdin"
	url := fmt.Sprintf("http://localhost:9000/v1/Authorities?Login=%s", login)

	resp, err := http.Get(url)
	if err != nil {
		log.Fatal(err)
	}
	defer resp.Body.Close()

	var result struct{ Items []struct{ Code, Name string } }
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		log.Fatal(err)
	}
	fmt.Println(result.Items)
}
