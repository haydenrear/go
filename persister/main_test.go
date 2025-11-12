package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/pgvector/pgvector-go"
)

func getTestDB(t *testing.T) *sql.DB {
	dbConnStr := os.Getenv("DATABASE_URL")
	if dbConnStr == "" {
		dbConnStr = "user=postgres password=postgres dbname=commit_diff_context host=localhost port=5419 sslmode=disable"
	}

	db, err := sql.Open("postgres", dbConnStr)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("failed to connect to database: %v", err)
	}

	return db
}

func cleanupDB(t *testing.T, db *sql.DB) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Delete in order of dependencies
	if _, err := db.ExecContext(ctx, "DELETE FROM symbol_signature"); err != nil {
		t.Logf("failed to cleanup symbol_signature: %v", err)
	}
	if _, err := db.ExecContext(ctx, "DELETE FROM symbol_reference"); err != nil {
		t.Logf("failed to cleanup symbol_reference: %v", err)
	}
	if _, err := db.ExecContext(ctx, "DELETE FROM code_index"); err != nil {
		t.Logf("failed to cleanup code_index: %v", err)
	}
}

func TestCreateCodeIndex(t *testing.T) {
	db := getTestDB(t)
	defer db.Close()
	defer cleanupDB(t, db)

	dm := &DBManager{db: db}
	ctx := context.Background()

	ci := CodeIndex{
		CodeIndexID:          "test-code-index-1",
		FilePath:             "/test/file.go",
		DeNormalizedFilePath: "/test/file.go",
		AstHash:              "hash123",
		SetAstHash:           "sethash123",
		Classifier:           "test-classifier",
		Embedding:            pgvector.NewVector([]float32{1.0, 2.0, 3.0}),
		DidResolveLazyRefs:   false,
		DidTimeOutOnLazyRefs: false,
		Root:                 json.RawMessage(`{"type":"root"}`),
		CodeRepoURL:          "https://github.com/test/repo",
		References:           json.RawMessage(`[]`),
	}

	err := dm.CreateOrUpdateCodeIndex(ctx, ci)
	if err != nil {
		t.Fatalf("failed to create code index: %v", err)
	}

	// Verify it was created
	var count int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM code_index WHERE code_index_id = $1", ci.CodeIndexID).Scan(&count)
	if err != nil {
		t.Fatalf("failed to query code index: %v", err)
	}

	if count != 1 {
		t.Fatalf("expected 1 code index, got %d", count)
	}

	// Verify audit fields
	var createdBy, modifiedBy string
	var createdTime, updatedTime time.Time
	err = db.QueryRowContext(ctx, "SELECT created_by, modified_by, created_time, updated_time FROM code_index WHERE code_index_id = $1", ci.CodeIndexID).
		Scan(&createdBy, &modifiedBy, &createdTime, &updatedTime)
	if err != nil {
		t.Fatalf("failed to query audit fields: %v", err)
	}

	if createdBy != "GO_SERVICE" {
		t.Fatalf("expected created_by to be GO_SERVICE, got %s", createdBy)
	}

	if modifiedBy != "GO_SERVICE" {
		t.Fatalf("expected modified_by to be GO_SERVICE, got %s", modifiedBy)
	}

	if createdTime.IsZero() {
		t.Fatal("created_time should not be zero")
	}

	if updatedTime.IsZero() {
		t.Fatal("updated_time should not be zero")
	}
}

func TestUpdateCodeIndex(t *testing.T) {
	db := getTestDB(t)
	defer db.Close()
	defer cleanupDB(t, db)

	dm := &DBManager{db: db}
	ctx := context.Background()

	ci := CodeIndex{
		CodeIndexID:          "test-code-index-2",
		FilePath:             "/test/file.go",
		DeNormalizedFilePath: "/test/file.go",
		AstHash:              "hash123",
		SetAstHash:           "sethash123",
		Classifier:           "test-classifier",
		Embedding:            pgvector.NewVector([]float32{1.0, 2.0, 3.0}),
		Root:                 json.RawMessage(`{"type":"root"}`),
		CodeRepoURL:          "https://github.com/test/repo",
		References:           json.RawMessage(`[]`),
	}

	// Create it first
	err := dm.CreateOrUpdateCodeIndex(ctx, ci)
	if err != nil {
		t.Fatalf("failed to create code index: %v", err)
	}

	time.Sleep(100 * time.Millisecond) // Ensure time difference

	// Get original creation time
	var originalCreatedTime time.Time
	db.QueryRowContext(ctx, "SELECT created_time FROM code_index WHERE code_index_id = $1", ci.CodeIndexID).
		Scan(&originalCreatedTime)

	// Update it
	ci.FilePath = "/updated/file.go"
	err = dm.CreateOrUpdateCodeIndex(ctx, ci)
	if err != nil {
		t.Fatalf("failed to update code index: %v", err)
	}

	// Verify it was updated
	var filePath string
	var createdTime, updatedTime time.Time
	err = db.QueryRowContext(ctx, "SELECT file_path, created_time, updated_time FROM code_index WHERE code_index_id = $1", ci.CodeIndexID).
		Scan(&filePath, &createdTime, &updatedTime)
	if err != nil {
		t.Fatalf("failed to query code index: %v", err)
	}

	if filePath != "/updated/file.go" {
		t.Fatalf("expected file_path to be updated, got %s", filePath)
	}

	if !createdTime.Equal(originalCreatedTime) {
		t.Fatal("created_time should not change on update")
	}

	if updatedTime.Before(createdTime) {
		t.Fatal("updated_time should be >= created_time")
	}
}

func TestCreateSymbolReference(t *testing.T) {
	db := getTestDB(t)
	defer db.Close()
	defer cleanupDB(t, db)

	dm := &DBManager{db: db}
	ctx := context.Background()

	// First create a code index
	ci := CodeIndex{
		CodeIndexID: "test-code-index-3",
		FilePath:    "/test/file.go",
		Root:        json.RawMessage(`{"type":"root"}`),
		References:  json.RawMessage(`[]`),
	}
	dm.CreateOrUpdateCodeIndex(ctx, ci)

	sr := SymbolReference{
		SymbolReferenceID:      "test-symbol-ref-1",
		Name:                   json.RawMessage(`{"symbolId":"sym1"}`),
		AstNodeTypes:           []int{0, 1},
		TargetFile:             "/test/target.go",
		DeNormalizedTargetFile: "/test/target.go",
		CodeIndexID:            "test-code-index-3",
		Locations:              json.RawMessage(`[]`),
		NavigationMetadata:     json.RawMessage(`{}`),
		SymbolSignatures:       json.RawMessage(`[]`),
	}

	err := dm.CreateOrUpdateSymbolReference(ctx, sr)
	if err != nil {
		t.Fatalf("failed to create symbol reference: %v", err)
	}

	// Verify it was created
	var count int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM symbol_reference WHERE symbol_reference_id = $1", sr.SymbolReferenceID).Scan(&count)
	if err != nil {
		t.Fatalf("failed to query symbol reference: %v", err)
	}

	if count != 1 {
		t.Fatalf("expected 1 symbol reference, got %d", count)
	}
}

func TestCreateSymbolSignature(t *testing.T) {
	db := getTestDB(t)
	defer db.Close()
	defer cleanupDB(t, db)

	dm := &DBManager{db: db}
	ctx := context.Background()

	ss := SymbolSignature{
		SymbolSignatureID:         "test-sig-1",
		SymbolPath:                "com.example.Class.method",
		UnsanitizedSymbolPath:     "com.example.Class.method",
		SymbolID:                  "sym-123",
		ReferenceTypePath:         "com.example.RefType",
		AstNodeType:               0,
		SymbolSignatureClassifier: "test-classifier",
	}

	err := dm.CreateOrUpdateSymbolSignature(ctx, ss)
	if err != nil {
		t.Fatalf("failed to create symbol signature: %v", err)
	}

	// Verify it was created
	var count int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM symbol_signature WHERE symbol_signature_id = $1", ss.SymbolSignatureID).Scan(&count)
	if err != nil {
		t.Fatalf("failed to query symbol signature: %v", err)
	}

	if count != 1 {
		t.Fatalf("expected 1 symbol signature, got %d", count)
	}
}

func TestCodeIndexWithReferences(t *testing.T) {
	db := getTestDB(t)
	defer db.Close()
	defer cleanupDB(t, db)

	dm := &DBManager{db: db}
	ctx := context.Background()

	// Create symbol signatures for the references
	ss := SymbolSignature{
		SymbolSignatureID:         "test-sig-2",
		SymbolPath:                "com.example.Class.method",
		UnsanitizedSymbolPath:     "com.example.Class.method",
		SymbolID:                  "sym-123",
		ReferenceTypePath:         "com.example.RefType",
		AstNodeType:               0,
		SymbolSignatureClassifier: "test-classifier",
	}

	// Create a symbol reference with a signature
	sigJSON, _ := json.Marshal([]SymbolSignature{ss})
	sr := SymbolReference{
		SymbolReferenceID:      "test-symbol-ref-2",
		Name:                   json.RawMessage(`{"symbolId":"sym1"}`),
		AstNodeTypes:           []int{0},
		TargetFile:             "/test/target.go",
		DeNormalizedTargetFile: "/test/target.go",
		CodeIndexID:            "test-code-index-4",
		Locations:              json.RawMessage(`[]`),
		NavigationMetadata:     json.RawMessage(`{}`),
		SymbolSignatures:       sigJSON,
	}

	// Create code index with references
	refsJSON, _ := json.Marshal([]SymbolReference{sr})
	ci := CodeIndex{
		CodeIndexID:          "test-code-index-4",
		FilePath:             "/test/file.go",
		DeNormalizedFilePath: "/test/file.go",
		AstHash:              "hash123",
		SetAstHash:           "sethash123",
		Classifier:           "test-classifier",
		Root:                 json.RawMessage(`{"type":"root"}`),
		CodeRepoURL:          "https://github.com/test/repo",
		References:           refsJSON,
	}

	err := dm.CreateOrUpdateCodeIndex(ctx, ci)
	if err != nil {
		t.Fatalf("failed to create code index with references: %v", err)
	}

	// Verify code index
	var ciCount int
	db.QueryRowContext(ctx, "SELECT COUNT(*) FROM code_index WHERE code_index_id = $1", ci.CodeIndexID).Scan(&ciCount)
	if ciCount != 1 {
		t.Fatalf("expected 1 code index, got %d", ciCount)
	}

	// Verify symbol reference
	var srCount int
	db.QueryRowContext(ctx, "SELECT COUNT(*) FROM symbol_reference WHERE symbol_reference_id = $1", sr.SymbolReferenceID).Scan(&srCount)
	if srCount != 1 {
		t.Fatalf("expected 1 symbol reference, got %d", srCount)
	}

	// Verify symbol signature
	var ssCount int
	db.QueryRowContext(ctx, "SELECT COUNT(*) FROM symbol_signature WHERE symbol_signature_id = $1", ss.SymbolSignatureID).Scan(&ssCount)
	if ssCount != 1 {
		t.Fatalf("expected 1 symbol signature, got %d", ssCount)
	}
}

func TestTransactionRollback(t *testing.T) {
	db := getTestDB(t)
	defer db.Close()
	defer cleanupDB(t, db)

	dm := &DBManager{db: db}
	ctx := context.Background()

	// Create a symbol reference with invalid reference - should fail
	sr := SymbolReference{
		SymbolReferenceID:      "test-symbol-ref-3",
		Name:                   json.RawMessage(`{"symbolId":"sym1"}`),
		AstNodeTypes:           []int{0},
		TargetFile:             "/test/target.go",
		DeNormalizedTargetFile: "/test/target.go",
		CodeIndexID:            "non-existent-code-index", // This code index doesn't exist
		Locations:              json.RawMessage(`[]`),
		NavigationMetadata:     json.RawMessage(`{}`),
		SymbolSignatures:       json.RawMessage(`[]`),
	}

	// This should fail due to foreign key constraint
	err := dm.CreateOrUpdateSymbolReference(ctx, sr)
	if err == nil {
		t.Fatal("expected error due to foreign key constraint")
	}

	// Verify the reference was not created
	var count int
	db.QueryRowContext(ctx, "SELECT COUNT(*) FROM symbol_reference WHERE symbol_reference_id = $1", sr.SymbolReferenceID).Scan(&count)
	if count != 0 {
		t.Fatalf("expected 0 symbol references due to transaction rollback, got %d", count)
	}
}

func BenchmarkCreateCodeIndex(b *testing.B) {
	db := getTestDB(&testing.T{})
	defer db.Close()
	defer cleanupDB(&testing.T{}, db)

	dm := &DBManager{db: db}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ci := CodeIndex{
			CodeIndexID:          fmt.Sprintf("bench-code-index-%d", i),
			FilePath:             "/test/file.go",
			DeNormalizedFilePath: "/test/file.go",
			AstHash:              "hash123",
			SetAstHash:           "sethash123",
			Classifier:           "test-classifier",
			Root:                 json.RawMessage(`{"type":"root"}`),
			CodeRepoURL:          "https://github.com/test/repo",
			References:           json.RawMessage(`[]`),
		}

		dm.CreateOrUpdateCodeIndex(ctx, ci)
	}
}
