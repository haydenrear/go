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

	_ "github.com/containerd/containerd/services/server/config"
	configLib "github.com/haydenrear/lib"
	"github.com/lib/pq"
	"github.com/pgvector/pgvector-go"
	"github.com/segmentio/kafka-go"
)

// Data structures mirroring Java entities
// Using json.RawMessage for polymorphic types to pass through JSON without deserialization

type SymbolReference struct {
	SymbolReferenceID      string          `json:"symbolReferenceId"`
	Name                   json.RawMessage `json:"name"`
	AstNodeTypes           []int           `json:"astNodeTypes"`
	TargetFile             string          `json:"targetFile"`
	DeNormalizedTargetFile string          `json:"deNormalizedTargetFile"`
	CodeIndexID            string          `json:"codeIndexId"`
	Locations              json.RawMessage `json:"locations"`
	NavigationMetadata     json.RawMessage `json:"navigationMetadata"`
	SymbolSignatures       json.RawMessage `json:"symbolSignatures"`
	CreatedTime            time.Time       `json:"createdTime"`
	UpdatedTime            time.Time       `json:"updatedTime"`
	CreatedBy              string          `json:"createdBy"`
	UpdatedBy              string          `json:"updatedBy"`
}

type CodeIndex struct {
	CodeIndexID          string          `json:"codeIndexId"`
	FilePath             string          `json:"filePath"`
	DeNormalizedFilePath string          `json:"deNormalizedFilePath"`
	AstHash              string          `json:"astHash"`
	SetAstHash           string          `json:"setAstHash"`
	Classifier           string          `json:"classifier"`
	Embedding            pgvector.Vector `json:"embedding"`
	DidResolveLazyRefs   bool            `json:"didResolveLazyRefs"`
	DidTimeOutOnLazyRefs bool            `json:"didTimeOutOnLazyRefs"`
	Root                 json.RawMessage `json:"root"`
	CodeRepoURL          string          `json:"codeRepoUrl"`
	References           json.RawMessage `json:"references"`
	CreatedTime          time.Time       `json:"createdTime"`
	UpdatedTime          time.Time       `json:"updatedTime"`
	CreatedBy            string          `json:"createdBy"`
	UpdatedBy            string          `json:"updatedBy"`
}

type SymbolSignature struct {
	SymbolSignatureID         string    `json:"symbolSignatureId"`
	SymbolPath                string    `json:"symbolPath"`
	UnsanitizedSymbolPath     string    `json:"unsanitizedSymbolPath"`
	SymbolID                  string    `json:"symbolId"`
	ReferenceTypePath         string    `json:"referenceTypePath"`
	AstNodeType               int       `json:"astNodeType"`
	SymbolSignatureClassifier string    `json:"symbolSignatureClassifier"`
	CreatedTime               time.Time `json:"createdTime"`
	UpdatedTime               time.Time `json:"updatedTime"`
	CreatedBy                 string    `json:"createdBy"`
	UpdatedBy                 string    `json:"updatedBy"`
}

type PersisterConfig struct {
	ConnectionString string
	KafkaBroker      string
	IndexTopic       string
}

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

// CreateOrUpdateCodeIndex creates or updates a code index and all its symbol references in a transaction
func (dm *DBManager) CreateOrUpdateCodeIndex(ctx context.Context, ci CodeIndex) error {
	tx, err := dm.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	// Check if it exists
	var exists bool
	err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM code_index WHERE code_index_id = $1)", ci.CodeIndexID).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check if code index exists: %w", err)
	}

	if exists {
		// Update existing code index
		query := `
			UPDATE code_index
			SET file_path = $1, de_normalized_file_path = $2, ast_hash = $3,
				set_ast_hash = $4, classifier = $5, embedding = $6,
				did_resolve_lazy_refs = $7, did_time_out_on_lazy_refs = $8, root = $9,
				updated_time = NOW(), modified_by = $10
			WHERE code_index_id = $11
		`

		_, err = tx.ExecContext(ctx, query,
			ci.FilePath,
			ci.DeNormalizedFilePath,
			ci.AstHash,
			ci.SetAstHash,
			ci.Classifier,
			ci.Embedding,
			ci.DidResolveLazyRefs,
			ci.DidTimeOutOnLazyRefs,
			ci.Root,
			"GO_SERVICE",
			ci.CodeIndexID,
		)

		if err != nil {
			return fmt.Errorf("failed to update code index: %w", err)
		}
	} else {
		// Create new code index
		query := `
			INSERT INTO code_index (code_index_id, file_path, de_normalized_file_path, ast_hash,
				set_ast_hash, classifier, embedding, did_resolve_lazy_refs, did_time_out_on_lazy_refs, root, code_repo_url,
				created_time, updated_time, created_by, modified_by)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW(), NOW(), $12, $12)
			ON CONFLICT (code_index_id) DO NOTHING
		`

		_, err := tx.ExecContext(ctx, query,
			ci.CodeIndexID,
			ci.FilePath,
			ci.DeNormalizedFilePath,
			ci.AstHash,
			ci.SetAstHash,
			ci.Classifier,
			ci.Embedding,
			ci.DidResolveLazyRefs,
			ci.DidTimeOutOnLazyRefs,
			ci.Root,
			ci.CodeRepoURL,
			"GO_SERVICE",
		)

		if err != nil {
			return fmt.Errorf("failed to insert code index: %w", err)
		}
	}

	// Process symbol references (create or update) and their signatures
	if len(ci.References) > 0 {
		var symbolReferences []SymbolReference
		if err := json.Unmarshal(ci.References, &symbolReferences); err != nil {
			log.Printf("Warning: failed to unmarshal symbol references for code index %s: %v", ci.CodeIndexID, err)
			// Don't fail the entire code index operation due to reference parsing issues
		} else {
			for _, sr := range symbolReferences {
				if err := dm.createOrUpdateSymbolReferenceInTx(ctx, tx, sr); err != nil {
					log.Printf("Error creating or updating symbol reference %s: %v", sr.SymbolReferenceID, err)
					// Continue with other references instead of failing the entire code index
				}
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// createOrUpdateSymbolReferenceInTx creates or updates a symbol reference within a transaction
func (dm *DBManager) createOrUpdateSymbolReferenceInTx(ctx context.Context, tx *sql.Tx, sr SymbolReference) error {
	// Check if it exists
	var exists bool
	err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM symbol_reference WHERE symbol_reference_id = $1)", sr.SymbolReferenceID).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check if symbol reference exists: %w", err)
	}

	if exists {
		// Update existing symbol reference
		query := `
			UPDATE symbol_reference
			SET name = $1, 
				ast_node_types = $2, 
				locations = $3,
				navigation_metadata = $4, 
				updated_time = NOW(), 
				modified_by = $5
			WHERE symbol_reference_id = $6
		`

		_, err = tx.ExecContext(ctx, query,
			sr.Name,
			pq.Array(sr.AstNodeTypes),
			sr.Locations,
			sr.NavigationMetadata,
			"GO_SERVICE",
			sr.SymbolReferenceID,
		)

		if err != nil {
			return fmt.Errorf("failed to update symbol reference: %w", err)
		}
	} else {
		// Create new symbol reference
		query := `
			INSERT INTO symbol_reference (symbol_reference_id, name, ast_node_types, target_file,
				de_normalized_target_file, code_index_code_index_id, locations, navigation_metadata,
				created_time, updated_time, created_by, modified_by)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW(), NOW(), $9, $9)
			ON CONFLICT (symbol_reference_id) DO NOTHING
		`

		_, err := tx.ExecContext(ctx, query,
			sr.SymbolReferenceID,
			sr.Name,
			pq.Array(sr.AstNodeTypes),
			sr.TargetFile,
			sr.DeNormalizedTargetFile,
			sr.CodeIndexID,
			sr.Locations,
			sr.NavigationMetadata,
			"GO_SERVICE",
		)

		if err != nil {
			return fmt.Errorf("failed to insert symbol reference: %w", err)
		}
	}

	// Save symbol signatures if present (create new ones or update existing)
	if len(sr.SymbolSignatures) > 0 {
		var symbolSignatures []SymbolSignature
		if err := json.Unmarshal(sr.SymbolSignatures, &symbolSignatures); err != nil {
			return fmt.Errorf("failed to unmarshal symbol signatures: %w", err)
		}

		for _, ss := range symbolSignatures {
			if err := dm.createOrUpdateSymbolSignatureInTx(ctx, tx, ss); err != nil {
				log.Printf("Error creating or updating symbol signature %s: %v", ss.SymbolSignatureID, err)
				// Continue with other signatures instead of failing the entire update
			}
		}
	}

	return nil
}

// CreateOrUpdateSymbolReference creates or updates a symbol reference and all its symbol signatures
func (dm *DBManager) CreateOrUpdateSymbolReference(ctx context.Context, sr SymbolReference) error {
	tx, err := dm.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	if err := dm.createOrUpdateSymbolReferenceInTx(ctx, tx, sr); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// createOrUpdateSymbolSignatureInTx creates or updates a symbol signature within a transaction
func (dm *DBManager) createOrUpdateSymbolSignatureInTx(ctx context.Context, tx *sql.Tx, ss SymbolSignature) error {
	// Check if it exists
	var exists bool
	err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM symbol_signature WHERE symbol_signature_id = $1)", ss.SymbolSignatureID).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check if symbol signature exists: %w", err)
	}

	if exists {
		// Update existing symbol signature
		query := `
			UPDATE symbol_signature
			SET symbol_path = $1, unsanitized_symbol_path = $2, reference_type_path = $3,
				symbol_signature_classifier = $4, updated_time = NOW(), modified_by = $5
			WHERE symbol_signature_id = $6
		`

		_, err = tx.ExecContext(ctx, query,
			ss.SymbolPath,
			ss.UnsanitizedSymbolPath,
			ss.ReferenceTypePath,
			ss.SymbolSignatureClassifier,
			"GO_SERVICE",
			ss.SymbolSignatureID,
		)

		if err != nil {
			return fmt.Errorf("failed to update symbol signature: %w", err)
		}
	} else {
		// Create new symbol signature
		query := `
			INSERT INTO symbol_signature (symbol_signature_id, symbol_path, unsanitized_symbol_path,
				symbol_id, reference_type_path, ast_node_type, symbol_signature_classifier,
				created_time, updated_time, created_by, modified_by)
			VALUES ($1, $2, $3, $4, $5, $6, $7, NOW(), NOW(), $8, $8)
			ON CONFLICT (symbol_signature_id) DO NOTHING
		`

		_, err := tx.ExecContext(ctx, query,
			ss.SymbolSignatureID,
			ss.SymbolPath,
			ss.UnsanitizedSymbolPath,
			ss.SymbolID,
			ss.ReferenceTypePath,
			ss.AstNodeType,
			ss.SymbolSignatureClassifier,
			"GO_SERVICE",
		)

		if err != nil {
			return fmt.Errorf("failed to insert symbol signature: %w", err)
		}
	}

	return nil
}

// CreateOrUpdateSymbolSignature creates or updates a symbol signature
func (dm *DBManager) CreateOrUpdateSymbolSignature(ctx context.Context, ss SymbolSignature) error {
	tx, err := dm.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	if err := dm.createOrUpdateSymbolSignatureInTx(ctx, tx, ss); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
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
	toSaveRaw, ok := event["toSave"]
	if !ok {
		return fmt.Errorf("missing toSave field in AppendCodeIndex event")
	}

	toSaveJSON, err := json.Marshal(toSaveRaw)
	if err != nil {
		return fmt.Errorf("failed to marshal toSave: %w", err)
	}

	var codeIndices []CodeIndex
	if err := json.Unmarshal(toSaveJSON, &codeIndices); err != nil {
		return fmt.Errorf("failed to unmarshal code indices: %w", err)
	}

	for _, ci := range codeIndices {
		if err := kc.db.CreateOrUpdateCodeIndex(ctx, ci); err != nil {
			log.Printf("Error creating or updating code index %s: %v", ci.CodeIndexID, err)
			// Continue with other records instead of failing the entire batch
		}
	}

	return nil
}

func (kc *KafkaConsumer) handleUpdateAppendSymbolReference(ctx context.Context, event map[string]interface{}) error {
	symbolsRaw, ok := event["symbols"]
	if !ok {
		return fmt.Errorf("missing symbols field in UpdateAppendSymbolReference event")
	}

	symbolsJSON, err := json.Marshal(symbolsRaw)
	if err != nil {
		return fmt.Errorf("failed to marshal symbols: %w", err)
	}

	var symbolReferences []SymbolReference
	if err := json.Unmarshal(symbolsJSON, &symbolReferences); err != nil {
		return fmt.Errorf("failed to unmarshal symbol references: %w", err)
	}

	for _, sr := range symbolReferences {
		if err := kc.db.CreateOrUpdateSymbolReference(ctx, sr); err != nil {
			log.Printf("Error creating or updating symbol reference %s: %v", sr.SymbolReferenceID, err)
			// Continue with other records
		}
	}

	return nil
}

func (kc *KafkaConsumer) handleUpdateAppendSymbolSignature(ctx context.Context, event map[string]interface{}) error {
	signaturesRaw, ok := event["symbolSignatures"]
	if !ok {
		return fmt.Errorf("missing symbolSignatures field in UpdateAppendSymbolSignature event")
	}

	signaturesJSON, err := json.Marshal(signaturesRaw)
	if err != nil {
		return fmt.Errorf("failed to marshal symbol signatures: %w", err)
	}

	var symbolSignatures []SymbolSignature
	if err := json.Unmarshal(signaturesJSON, &symbolSignatures); err != nil {
		return fmt.Errorf("failed to unmarshal symbol signatures: %w", err)
	}

	for _, ss := range symbolSignatures {
		if err := kc.db.CreateOrUpdateSymbolSignature(ctx, ss); err != nil {
			log.Printf("Error creating or updating symbol signature %s: %v", ss.SymbolSignatureID, err)
			// Continue with other records
		}
	}

	return nil
}

func (kc *KafkaConsumer) handleUpdateCodeIndex(ctx context.Context, event map[string]interface{}) error {
	codeIndexRaw, ok := event["codeIndex"]
	if !ok {
		return fmt.Errorf("missing codeIndex field in UpdateCodeIndex event")
	}

	codeIndexJSON, err := json.Marshal(codeIndexRaw)
	if err != nil {
		return fmt.Errorf("failed to marshal codeIndex: %w", err)
	}

	var codeIndex CodeIndex
	if err := json.Unmarshal(codeIndexJSON, &codeIndex); err != nil {
		return fmt.Errorf("failed to unmarshal code index: %w", err)
	}

	if err := kc.db.CreateOrUpdateCodeIndex(ctx, codeIndex); err != nil {
		return fmt.Errorf("error creating or updating code index: %w", err)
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
	configFile := os.Getenv("PERSISTER_CONFIG")

	if configFile == "" {
		configFile = "resources/persister.toml"
	}
	persister := PersisterConfig{}
	err := configLib.LoadConfig(configFile, persister)

	if err != nil {
		log.Fatalf("Failed to initialize configuration properties: %v", err)
	}

	dbConnectionString := persister.ConnectionString

	kafkaBrokers := []string{persister.KafkaBroker}
	kafkaTopic := persister.IndexTopic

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
