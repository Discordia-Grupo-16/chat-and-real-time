package repository

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/text/unicode/norm"
)

// BannedWordsCollection stores server-scoped prohibited words.
const BannedWordsCollection = "bannedWords"

// BannedWordsIndexes supports checking the active words for one server.
func BannedWordsIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "serverId", Value: 1}, {Key: "prohibited", Value: 1}}},
	}
}

// BannedWordStore persists the prohibited-word projection shared by all chat
// instances.
type BannedWordStore struct {
	coll *mongo.Collection
}

// NewBannedWordStore creates a prohibited-word store over db.
func NewBannedWordStore(db *mongo.Database) *BannedWordStore {
	return &BannedWordStore{coll: db.Collection(BannedWordsCollection)}
}

// ApplyBannedWord applies a community event unless a newer event for that
// server/word ID has already been processed.
func (s *BannedWordStore) ApplyBannedWord(
	ctx context.Context, serverID, wordID, word string, prohibited bool, occurredAt time.Time,
) (bool, error) {
	wordID = strings.TrimSpace(wordID)
	if wordID == "" {
		return false, fmt.Errorf("banned word ID is empty")
	}
	word = normalizeBannedWord(word)
	if word == "" {
		return false, fmt.Errorf("banned word is empty")
	}
	id := serverID + "\x00" + wordID
	filter := bson.M{
		"_id": id,
		"$or": bson.A{
			bson.M{"eventAt": bson.M{"$lt": occurredAt}},
			bson.M{"eventAt": bson.M{"$exists": false}},
		},
	}
	update := bson.M{"$set": bson.M{
		"serverId":   serverID,
		"word":       word,
		"prohibited": prohibited,
		"eventAt":    occurredAt,
	}}
	result, err := s.coll.UpdateOne(ctx, filter, update, options.UpdateOne().SetUpsert(true))
	if err != nil {
		// A stale event can race a newer upsert and hit the existing _id while
		// its timestamp predicate no longer matches. That event is a no-op.
		if mongo.IsDuplicateKeyError(err) {
			return false, nil
		}
		return false, fmt.Errorf("apply banned word: %w", err)
	}
	return result.UpsertedCount > 0 || result.ModifiedCount > 0, nil
}

// ForgetServerBannedWords removes all prohibited-word projection rows for a
// permanently deleted server.
func (s *BannedWordStore) ForgetServerBannedWords(ctx context.Context, serverID string) error {
	if _, err := s.coll.DeleteMany(ctx, bson.M{"serverId": serverID}); err != nil {
		return fmt.Errorf("forget banned words for server: %w", err)
	}
	return nil
}

// ContainsBannedWord reports whether content contains any prohibited word
// belonging to serverID. Matching is case-insensitive and requires a
// non-letter/non-number boundary around the configured word.
func (s *BannedWordStore) ContainsBannedWord(ctx context.Context, serverID, content string) (bool, error) {
	cursor, err := s.coll.Find(ctx, bson.M{"serverId": serverID, "prohibited": true},
		options.Find().SetProjection(bson.M{"word": 1}))
	if err != nil {
		return false, fmt.Errorf("find banned words: %w", err)
	}
	defer cursor.Close(ctx)

	content = normalizeBannedWord(content)
	for cursor.Next(ctx) {
		var doc struct {
			Word string `bson:"word"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return false, fmt.Errorf("decode banned word: %w", err)
		}
		if containsNormalizedBannedWord(content, normalizeBannedWord(doc.Word)) {
			return true, nil
		}
	}
	if err := cursor.Err(); err != nil {
		return false, fmt.Errorf("read banned words: %w", err)
	}
	return false, nil
}

func normalizeBannedWord(word string) string {
	decomposed := norm.NFD.String(strings.ToLower(strings.TrimSpace(word)))
	var normalized strings.Builder
	normalized.Grow(len(decomposed))
	for _, r := range decomposed {
		if !unicode.Is(unicode.Mn, r) {
			normalized.WriteRune(r)
		}
	}
	return normalized.String()
}

func containsBannedWord(content, word string) bool {
	return containsNormalizedBannedWord(normalizeBannedWord(content), normalizeBannedWord(word))
}

func containsNormalizedBannedWord(content, word string) bool {
	if word == "" {
		return false
	}
	for start := 0; start < len(content); {
		relative := strings.Index(content[start:], word)
		if relative < 0 {
			return false
		}
		begin := start + relative
		end := begin + len(word)
		leftBoundary := begin == 0 || !isWordRune(runeAtEnd(content[:begin]))
		rightBoundary := end == len(content) || !isWordRune(runeAtStart(content[end:]))
		if leftBoundary && rightBoundary {
			return true
		}
		start = begin + 1
	}
	return false
}

func runeAtEnd(value string) rune {
	r, _ := utf8.DecodeLastRuneInString(value)
	return r
}

func runeAtStart(value string) rune {
	r, _ := utf8.DecodeRuneInString(value)
	return r
}

func isWordRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsNumber(r) || r == '_'
}
