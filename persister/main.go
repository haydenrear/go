package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	_ "github.com/lib/pq"
)

// Data structures mirroring Java entities

type Symbol struct {
	SymbolID           string                    `json:"symbolId"`
	SelfSymbol         *SymbolType               `json:"selfSymbol"`
	ChildSymbols       []SymbolType              `json:"childSymbols"`
	AstNodeTypes       map[string]interface{}    `json:"astNodeTypes"`
}

type SymbolType struct {
	PropagatedSymbolID string              `json:"propagatedSymbolId"`
	AstNodeType        string              `json:"astNodeType"`
	Symbol             []string            `json:"symbol"`
	Classifier         string              `json:"classifier"`
	ReferenceLocation  *SymbolMetadata     `json:"referenceLocation"`
}

type SymbolMetadata struct {
	StartLine   int `json:"startLine"`
	EndLine     int `json:"endLine"`
	StartColumn int `json:"startColumn"`
	EndColumn   int `json:"endColumn"`
}

type ReferenceLocation struct {
	StartLine   int `json:"startLine"`
	EndLine     int `json:"endLine"`
	StartColumn int `json:"startColumn"`
	EndColumn   int `json:"endColumn"`
	Level       int `json:"level"`
	Offset      int `json:"offset"`
}

type SymbolReference struct {
	SymbolReferenceID    string                  `json:"symbolReferenceId"`
	Name                 Symbol                  `json:"name"`
	AstNodeTypes         []string                `json:"astNodeTypes"`
	TargetFile           string                  `json:"targetFile"`
	DeNormalizedTargetFile string                `json:"deNormalizedTargetFile"`
	CodeIndexID          string                  `json:"codeIndexId"`
	Locations            []ReferenceLocation     `json:"locations"`
	NavigationMetadata   map[string]interface{}  `json:"navigationMetadata"`
	SymbolSignatures     []SymbolSignature       `json:"symbolSignatures"`
}

type SymbolSignature struct {
	SymbolSignatureID    string                  `json:"symbolSignatureId"`
	SymbolPath           string                  `json:"symbolPath"`
	UnsanitizedSymbolPath string                 `json:"unsanitizedSymbolPath"`
	SymbolID             string                  `json:"symbolId"`
	ReferenceTypePath    string                  `json:"referenceTypePath"`
	AstNodeType          string                  `json:"astNodeType"`
	SymbolSignatureClassifier string              `json:"symbolSignatureClassifier"`
}

type AstNode struct {
	Type        []string               `json:"type"`
	TagNames    []string               `json:"tagNames"`
	Name        Symbol                 `json:"name"`
	Value       string                 `json:"value"`
	StartLine   int                    `json:"startLine"`
	EndLine     int                    `json:"endLine"`
	StartColumn int                    `json:"startColumn"`
	EndColumn   int                    `json:"endColumn"`
	FilePath    string                 `json:"filePath"`
	Language    string                 `json:"language"`
	Children    []AstNode              `json:"children"`
	Metadata    map[string]interface{} `json:"metadata"`
	References  []SymbolReference      `json:"references"`
}

type CodeIndex struct {
	CodeIndexID            string           `json:"codeIndexId"`
	FilePath               string           `json:"filePath"`
	DeNormalizedFilePath   string           `json:"deNormalizedFilePath"`
	AstHash                string           `json:"astHash"`
	SetAstHash             string           `json:"setAstHash"`
	Classifier             string           `json:"classifier"`
	Embedding              []float32        `json:"embedding"`
	References             []SymbolReference `json:"references"`
	DidResolveLazyRefs     bool             `json:"didResolveLazyRefs"`
	DidTimeOutOnLazyRefs   bool             `json:"didTimeOutOnLazyRefs"`
	Root                   AstNode          `json:"root"`
	CodeRepoURL            string           `json:"codeRepoUrl"`
}

// IndexEvent types
type IndexEvent interface {
	eventType() string
}

type AppendCodeIndex struct {
	ToSave []CodeIndex `json:"toSave"`
}

func (a AppendCodeIndex) eventType() string { return "AppendCodeIndex" }

type UpdateAppendSymbolReference struct {
	Symbols []SymbolReference `json:"symbols"`
}

func (u UpdateAppendSymbolReference) eventType() string { return "UpdateAppendSymbolReference" }

type UpdateAppendSymbolSignature struct {
	SymbolSignatures []SymbolSignature `json:"symbolSignatures"`
}

func (u UpdateAppendSymbolSignature) eventType() string { return "UpdateAppendSymbolSignature" }

type UpdateCodeIndex struct {
	CodeIndex CodeIndex `json:"codeIndex"`
}

func (u UpdateCodeIndex) eventType() string { return "UpdateCodeIndex" }

// Database manager
type DBManager struct {
	db *sql.DB
	mu sync.Mutex
}

func NewDBManager(connectionString string) (*DBManager, error) {
	db, err := sql.Open("postgres", connectionString)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)

	return &DBManager{db: db}, nil
}

func (dm *DBManager) Close() error {
	return dm.db.Close()
}

// CreateCodeIndex creates a new code index or ignores if exists
func (dm *DBManager) CreateCodeIndex(ctx context.Context, ci CodeIndex) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	query := `
		INSERT INTO code_index (code_index_id, file_path, de_normalized_file_path, ast_hash,
			set_ast_hash, classifier, embedding, did_resolve_lazy_refs, did_timeout_on_lazy_refs, root, code_repo_url)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (code_index_id) DO NOTHING
	`

	rootJSON, err := json.Marshal(ci.Root)
	if err != nil {
		return fmt.Errorf("failed to marshal root AstNode: %w", err)
	}

	_, err = dm.db.ExecContext(ctx, query,
		ci.CodeIndexID,
		ci.FilePath,
		ci.DeNormalizedFilePath,
		ci.AstHash,
		ci.SetAstHash,
		ci.Classifier,
		ci.Embedding,
		ci.DidResolveLazyRefs,
		ci.DidTimeOutOnLazyRefs,
		rootJSON,
		ci.CodeRepoURL,
	)

	if err != nil {
		return fmt.Errorf("failed to insert code index: %w", err)
	}

	return nil
}

// UpdateCodeIndex updates an existing code index, fails if not found
func (dm *DBManager) UpdateCodeIndex(ctx context.Context, ci CodeIndex) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	// First check if it exists
	var exists bool
	err := dm.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM code_index WHERE code_index_id = $1)", ci.CodeIndexID).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check if code index exists: %w", err)
	}

	if !exists {
		return fmt.Errorf("code index %s does not exist for update", ci.CodeIndexID)
	}

	query := `
		UPDATE code_index
		SET file_path = $1, de_normalized_file_path = $2, ast_hash = $3,
			set_ast_hash = $4, classifier = $5, embedding = $6,
			did_resolve_lazy_refs = $7, did_timeout_on_lazy_refs = $8, root = $9,
			updated_time = NOW()
		WHERE code_index_id = $10
	`

	rootJSON, err := json.Marshal(ci.Root)
	if err != nil {
		return fmt.Errorf("failed to marshal root AstNode: %w", err)
	}

	_, err = dm.db.ExecContext(ctx, query,
		ci.FilePath,
		ci.DeNormalizedFilePath,
		ci.AstHash,
		ci.SetAstHash,
		ci.Classifier,
		ci.Embedding,
		ci.DidResolveLazyRefs,
		ci.DidTimeOutOnLazyRefs,
		rootJSON,
		ci.CodeIndexID,
	)

	if err != nil {
		return fmt.Errorf("failed to update code index: %w", err)
	}

	return nil
}

// CreateSymbolReference creates a new symbol reference or ignores if exists
func (dm *DBManager) CreateSymbolReference(ctx context.Context, sr SymbolReference) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	nameJSON, err := json.Marshal(sr.Name)
	if err != nil {
		return fmt.Errorf("failed to marshal symbol name: %w", err)
	}

	query := `
		INSERT INTO symbol_reference (symbol_reference_id, name, ast_node_types, target_file,
			de_normalized_target_file, code_index_id, locations, navigation_metadata)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (symbol_reference_id) DO NOTHING
	`

	locationsJSON, err := json.Marshal(sr.Locations)
	if err != nil {
		return fmt.Errorf("failed to marshal locations: %w", err)
	}

	metadataJSON, err := json.Marshal(sr.NavigationMetadata)
	if err != nil {
		return fmt.Errorf("failed to marshal navigation metadata: %w", err)
	}

	_, err = dm.db.ExecContext(ctx, query,
		sr.SymbolReferenceID,
		nameJSON,
		sr.AstNodeTypes,
		sr.TargetFile,
		sr.DeNormalizedTargetFile,
		sr.CodeIndexID,
		locationsJSON,
		metadataJSON,
	)

	if err != nil {
		return fmt.Errorf("failed to insert symbol reference: %w", err)
	}

	return nil
}

// UpdateSymbolReference updates an existing symbol reference, fails if not found
func (dm *DBManager) UpdateSymbolReference(ctx context.Context, sr SymbolReference) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	// First check if it exists
	var exists bool
	err := dm.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM symbol_reference WHERE symbol_reference_id = $1)", sr.SymbolReferenceID).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check if symbol reference exists: %w", err)
	}

	if !exists {
		return fmt.Errorf("symbol reference %s does not exist for update", sr.SymbolReferenceID)
	}

	nameJSON, err := json.Marshal(sr.Name)
	if err != nil {
		return fmt.Errorf("failed to marshal symbol name: %w", err)
	}

	query := `
		UPDATE symbol_reference
		SET name = $1, ast_node_types = $2, locations = $3,
			navigation_metadata = $4, updated_time = NOW()
		WHERE symbol_reference_id = $5
	`

	locationsJSON, err := json.Marshal(sr.Locations)
	if err != nil {
		return fmt.Errorf("failed to marshal locations: %w", err)
	}

	metadataJSON, err := json.Marshal(sr.NavigationMetadata)
	if err != nil {
		return fmt.Errorf("failed to marshal navigation metadata: %w", err)
	}

	_, err = dm.db.ExecContext(ctx, query,
		nameJSON,
		sr.AstNodeTypes,
		locationsJSON,
		metadataJSON,
		sr.SymbolReferenceID,
	)

	if err != nil {
		return fmt.Errorf("failed to update symbol reference: %w", err)
	}

	return nil
}

// CreateSymbolSignature creates a new symbol signature or ignores if exists
func (dm *DBManager) CreateSymbolSignature(ctx context.Context, ss SymbolSignature) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	query := `
		INSERT INTO symbol_signature (symbol_signature_id, symbol_path, unsanitized_symbol_path,
			symbol_id, reference_type_path, ast_node_type, symbol_signature_classifier)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (symbol_signature_id) DO NOTHING
	`

	_, err := dm.db.ExecContext(ctx, query,
		ss.SymbolSignatureID,
		ss.SymbolPath,
		ss.UnsanitizedSymbolPath,
		ss.SymbolID,
		ss.ReferenceTypePath,
		ss.AstNodeType,
		ss.SymbolSignatureClassifier,
	)

	if err != nil {
		return fmt.Errorf("failed to insert symbol signature: %w", err)
	}

	return nil
}

// UpdateSymbolSignature updates an existing symbol signature, fails if not found
func (dm *DBManager) UpdateSymbolSignature(ctx context.Context, ss SymbolSignature) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	// First check if it exists
	var exists bool
	err := dm.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM symbol_signature WHERE symbol_signature_id = $1)", ss.SymbolSignatureID).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check if symbol signature exists: %w", err)
	}

	if !exists {
		return fmt.Errorf("symbol signature %s does not exist for update", ss.SymbolSignatureID)
	}

	query := `
		UPDATE symbol_signature
		SET symbol_path = $1, unsanitized_symbol_path = $2, reference_type_path = $3,
			symbol_signature_classifier = $4, updated_time = NOW()
		WHERE symbol_signature_id = $5
	`

	_, err = dm.db.ExecContext(ctx, query,
		ss.SymbolPath,
		ss.UnsanitizedSymbolPath,
		ss.ReferenceTypePath,
		ss.SymbolSignatureClassifier,
		ss.SymbolSignatureID,
	)

	if err != nil {
		return fmt.Errorf("failed to update symbol signature: %w", err)
	}

	return nil
}

// Kafka consumer
type KafkaConsumer struct {
	reader *kafka.Reader
	db     *DBManager
}

func NewKafkaConsumer(brokers []string, topic string, db *DBManager) *KafkaConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        "persister-group",
		StartOffset:    kafka.LastOffset,
		CommitInterval: time.Second,
	})

	return &KafkaConsumer{
		reader: reader,
		db:     db,
	}
}

func (kc *KafkaConsumer) Close() error {
	return kc.reader.Close()
}

// ProcessMessage handles an IndexEvent message
func (kc *KafkaConsumer) ProcessMessage(ctx context.Context, message kafka.Message) error {
	var rawEvent map[string]interface{}
	if err := json.Unmarshal(message.Value, &rawEvent); err != nil {
		return fmt.Errorf("failed to unmarshal message: %w", err)
	}

	// Determine event type and process accordingly
	eventType, ok := rawEvent["type"].(string)
	if !ok {
		// Try to infer type from structure
		if _, hasToSave := rawEvent["toSave"]; hasToSave {
			return kc.handleAppendCodeIndex(ctx, rawEvent)
		}
		if _, hasSymbols := rawEvent["symbols"]; hasSymbols {
			return kc.handleUpdateAppendSymbolReference(ctx, rawEvent)
		}
		if _, hasSignatures := rawEvent["symbolSignatures"]; hasSignatures {
			return kc.handleUpdateAppendSymbolSignature(ctx, rawEvent)
		}
		if _, hasCodeIndex := rawEvent["codeIndex"]; hasCodeIndex {
			return kc.handleUpdateCodeIndex(ctx, rawEvent)
		}
		return fmt.Errorf("unknown event type")
	}

	switch eventType {
	case "AppendCodeIndex":
		return kc.handleAppendCodeIndex(ctx, rawEvent)
	case "UpdateAppendSymbolReference":
		return kc.handleUpdateAppendSymbolReference(ctx, rawEvent)
	case "UpdateAppendSymbolSignature":
		return kc.handleUpdateAppendSymbolSignature(ctx, rawEvent)
	case "UpdateCodeIndex":
		return kc.handleUpdateCodeIndex(ctx, rawEvent)
	default:
		return fmt.Errorf("unknown event type: %s", eventType)
	}
}

func (kc *KafkaConsumer) handleAppendCodeIndex(ctx context.Context, event map[string]interface{}) error {
	var appendEvent AppendCodeIndex
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to remarshal event: %w", err)
	}

	if err := json.Unmarshal(data, &appendEvent); err != nil {
		return fmt.Errorf("failed to unmarshal AppendCodeIndex: %w", err)
	}

	for _, ci := range appendEvent.ToSave {
		if err := kc.db.CreateCodeIndex(ctx, ci); err != nil {
			log.Printf("Error creating code index %s: %v", ci.CodeIndexID, err)
			// Continue with other records instead of failing the entire batch
		}
	}

	return nil
}

func (kc *KafkaConsumer) handleUpdateAppendSymbolReference(ctx context.Context, event map[string]interface{}) error {
	var updateEvent UpdateAppendSymbolReference
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to remarshal event: %w", err)
	}

	if err := json.Unmarshal(data, &updateEvent); err != nil {
		return fmt.Errorf("failed to unmarshal UpdateAppendSymbolReference: %w", err)
	}

	for _, sr := range updateEvent.Symbols {
		if err := kc.db.UpdateSymbolReference(ctx, sr); err != nil {
			log.Printf("Error updating symbol reference %s: %v", sr.SymbolReferenceID, err)
			// Continue with other records
		}
	}

	return nil
}

func (kc *KafkaConsumer) handleUpdateAppendSymbolSignature(ctx context.Context, event map[string]interface{}) error {
	var updateEvent UpdateAppendSymbolSignature
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to remarshal event: %w", err)
	}

	if err := json.Unmarshal(data, &updateEvent); err != nil {
		return fmt.Errorf("failed to unmarshal UpdateAppendSymbolSignature: %w", err)
	}

	for _, ss := range updateEvent.SymbolSignatures {
		if err := kc.db.UpdateSymbolSignature(ctx, ss); err != nil {
			log.Printf("Error updating symbol signature %s: %v", ss.SymbolSignatureID, err)
			// Continue with other records
		}
	}

	return nil
}

func (kc *KafkaConsumer) handleUpdateCodeIndex(ctx context.Context, event map[string]interface{}) error {
	var updateEvent UpdateCodeIndex
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to remarshal event: %w", err)
	}

	if err := json.Unmarshal(data, &updateEvent); err != nil {
		return fmt.Errorf("failed to unmarshal UpdateCodeIndex: %w", err)
	}

	if err := kc.db.UpdateCodeIndex(ctx, updateEvent.CodeIndex); err != nil {
		return fmt.Errorf("error updating code index: %w", err)
	}

	return nil
}

// Start listening for messages
func (kc *KafkaConsumer) Start(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		message, err := kc.reader.FetchMessage(ctx)
		if err != nil {
			log.Printf("Error fetching message: %v", err)
			continue
		}

		log.Printf("Processing message: %s", string(message.Value))

		if err := kc.ProcessMessage(ctx, message); err != nil {
			log.Printf("Error processing message: %v", err)
		}

		if err := kc.reader.CommitMessages(ctx, message); err != nil {
			log.Printf("Error committing message: %v", err)
		}
	}
}

func main() {
	// Configuration
	dbConnectionString := os.Getenv("DATABASE_URL")
	if dbConnectionString == "" {
		dbConnectionString = "user=postgres password=postgres dbname=commit_diff_context host=localhost port=5432 sslmode=disable"
	}

	kafkaBrokers := []string{"localhost:9092"}
	kafkaTopic := "index-event"

	log.Println("Starting persister service...")

	// Initialize database
	dbManager, err := NewDBManager(dbConnectionString)
	if err != nil {
		log.Fatalf("Failed to initialize database: %v", err)
	}
	defer dbManager.Close()

	log.Println("Connected to database")

	// Initialize Kafka consumer
	consumer := NewKafkaConsumer(kafkaBrokers, kafkaTopic, dbManager)
	defer consumer.Close()

	log.Println("Connected to Kafka")

	// Context and signal handling
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start consuming
	go func() {
		if err := consumer.Start(ctx); err != nil && err != context.Canceled {
			log.Printf("Error in consumer: %v", err)
		}
	}()

	log.Println("Persister service started successfully. Listening for messages...")

	// Wait for shutdown signal
	<-sigChan
	log.Println("Shutdown signal received, gracefully stopping...")
	cancel()

	time.Sleep(time.Second) // Give consumer time to finish
	log.Println("Persister service stopped")
}
