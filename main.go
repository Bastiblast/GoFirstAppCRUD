package main

import (
	"encoding/json"
	"fmt"
	"io/ioutil"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/mux"
)

// Item model
type Item struct {
	ID          uint   `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

// DB structure
type DB struct {
	items    map[uint]Item
	lastID   uint
	mutex    sync.RWMutex
	saveChan chan struct{}
}

var db *DB

const dataFile = "\\\\ant\\dept-eu\\MRS1\\MRS1-Associates\\TOOLS\\SpecialProject\\items_backup.json"

func init() {
	db = &DB{
		items:    make(map[uint]Item),
		lastID:   0,
		saveChan: make(chan struct{}, 1),
	}
	go db.saveLoop()
}

func (db *DB) saveLoop() {
	for range db.saveChan {
		if err := db.saveToFile(); err != nil {
			log.Printf("Error saving data: %v", err)
		}
	}
}

func (db *DB) saveToFile() error {
	db.mutex.RLock()
	defer db.mutex.RUnlock()

	data := struct {
		Items  map[uint]Item `json:"items"`
		LastID uint          `json:"last_id"`
	}{
		Items:  db.items,
		LastID: db.lastID,
	}

	jsonData, err := json.MarshalIndent(data, "", "    ")
	if err != nil {
		return fmt.Errorf("error marshaling data: %v", err)
	}

	tempFile := dataFile + ".tmp"
	if err := ioutil.WriteFile(tempFile, jsonData, 0644); err != nil {
		return fmt.Errorf("error writing temporary file: %v", err)
	}

	if err := os.Rename(tempFile, dataFile); err != nil {
		return fmt.Errorf("error renaming temporary file: %v", err)
	}

	log.Printf("Data saved to %s: %d items, last ID: %d", dataFile, len(db.items), db.lastID)
	return nil
}

func loadFromFile() error {
	// Check if file exists
	if _, err := os.Stat(dataFile); os.IsNotExist(err) {
		log.Printf("No existing data file found at %s, starting with empty database", dataFile)
		return nil
	}

	data, err := ioutil.ReadFile(dataFile)
	if err != nil {
		return fmt.Errorf("error reading file: %v", err)
	}

	var loadedData struct {
		Items  map[uint]Item `json:"items"`
		LastID uint          `json:"last_id"`
	}

	if err := json.Unmarshal(data, &loadedData); err != nil {
		return fmt.Errorf("error unmarshaling data: %v", err)
	}

	db.mutex.Lock()
	defer db.mutex.Unlock()

	// Create a new map if it's nil
	if db.items == nil {
		db.items = make(map[uint]Item)
	}

	// Copy loaded data into the existing map
	for k, v := range loadedData.Items {
		db.items[k] = v
	}
	db.lastID = loadedData.LastID

	log.Printf("Data loaded from %s: %d items, last ID: %d", dataFile, len(db.items), db.lastID)
	return nil
}

func main() {
	// Load existing data
	if err := loadFromFile(); err != nil {
		log.Printf("Warning: Could not load existing data: %v", err)
	}

	// Initialize router
	router := mux.NewRouter()

	// Add middleware
	router.Use(corsMiddleware)
	router.Use(loggingMiddleware)

	// Define routes
	router.HandleFunc("/api/items", getItems).Methods("GET", "OPTIONS")
	router.HandleFunc("/api/items", createItem).Methods("POST", "OPTIONS")
	router.HandleFunc("/api/items/{id}", getItem).Methods("GET", "OPTIONS")
	router.HandleFunc("/api/items/{id}", updateItem).Methods("PUT", "OPTIONS")
	router.HandleFunc("/api/items/{id}", deleteItem).Methods("DELETE", "OPTIONS")

	// Create custom server with timeouts
	srv := &http.Server{
		Handler:      router,
		Addr:         "localhost:49152",
		WriteTimeout: 15 * time.Second,
		ReadTimeout:  15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Handle graceful shutdown
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
		<-sigChan

		log.Println("Received shutdown signal, saving data...")
		close(db.saveChan)      // This will trigger one last save and then exit the saveLoop
		time.Sleep(time.Second) // Give a second for the last save to complete
		os.Exit(0)
	}()

	log.Printf("Server starting on http://localhost:49152")
	log.Fatal(srv.ListenAndServe())
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		w.Header().Set("Access-Control-Max-Age", "3600")
		w.Header().Set("Content-Type", "application/json")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf(
			"%s %s %s",
			r.Method,
			r.RequestURI,
			time.Since(start),
		)
	})
}

func getItems(w http.ResponseWriter, r *http.Request) {
	db.mutex.RLock()
	defer db.mutex.RUnlock()

	items := make([]Item, 0, len(db.items))
	for _, item := range db.items {
		items = append(items, item)
	}
	json.NewEncoder(w).Encode(items)
}

func createItem(w http.ResponseWriter, r *http.Request) {
	log.Println("Received createItem request")

	var item Item
	body, err := ioutil.ReadAll(r.Body)
	if err != nil {
		log.Printf("Error reading request body: %v", err)
		http.Error(w, "Error reading request body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	log.Printf("Received body: %s", string(body))

	if err := json.Unmarshal(body, &item); err != nil {
		log.Printf("Error parsing JSON: %v", err)
		http.Error(w, "Error parsing JSON", http.StatusBadRequest)
		return
	}

	db.mutex.Lock()
	db.lastID++
	item.ID = db.lastID
	db.items[item.ID] = item
	itemCount := len(db.items)
	db.mutex.Unlock()

	log.Printf("Added item with ID: %d to database with %d total items", item.ID, itemCount)

	// Trigger save operation
	select {
	case db.saveChan <- struct{}{}:
		log.Println("Triggered save operation")
	default:
		log.Println("Save operation already queued")
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(item)
	log.Println("createItem request completed")
}

func getItem(w http.ResponseWriter, r *http.Request) {
	params := mux.Vars(r)
	id := parseUintParam(params["id"])

	db.mutex.RLock()
	defer db.mutex.RUnlock()

	item, exists := db.items[id]
	if !exists {
		http.Error(w, "Item not found", http.StatusNotFound)
		return
	}

	json.NewEncoder(w).Encode(item)
}

func updateItem(w http.ResponseWriter, r *http.Request) {
	params := mux.Vars(r)
	id := parseUintParam(params["id"])

	var updatedItem Item
	if err := json.NewDecoder(r.Body).Decode(&updatedItem); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	db.mutex.Lock()
	defer db.mutex.Unlock()

	if _, exists := db.items[id]; !exists {
		http.Error(w, "Item not found", http.StatusNotFound)
		return
	}

	updatedItem.ID = id
	db.items[id] = updatedItem

	// Trigger save operation
	select {
	case db.saveChan <- struct{}{}:
		log.Println("Triggered save operation")
	default:
		log.Println("Save operation already queued")
	}

	json.NewEncoder(w).Encode(updatedItem)
}

func deleteItem(w http.ResponseWriter, r *http.Request) {
	params := mux.Vars(r)
	id := parseUintParam(params["id"])

	db.mutex.Lock()
	defer db.mutex.Unlock()

	if _, exists := db.items[id]; !exists {
		http.Error(w, "Item not found", http.StatusNotFound)
		return
	}

	delete(db.items, id)

	// Trigger save operation
	select {
	case db.saveChan <- struct{}{}:
		log.Println("Triggered save operation")
	default:
		log.Println("Save operation already queued")
	}

	w.WriteHeader(http.StatusNoContent)
}

func parseUintParam(param string) uint {
	var id uint
	_, err := fmt.Sscanf(param, "%d", &id)
	if err != nil {
		log.Printf("Error parsing ID: %v", err)
		return 0
	}
	return id
}
