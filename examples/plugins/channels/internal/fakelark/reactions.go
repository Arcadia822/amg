package fakelark

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

type Reaction struct {
	ID         string
	MessageID  string
	EmojiType  string
	OperatorID string
}

func (s *Server) Reactions(messageID string) []Reaction {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []Reaction{}
	for _, reaction := range s.reactions {
		if reaction.MessageID == messageID {
			out = append(out, reaction)
		}
	}
	return out
}

func (s *Server) SetReactionError(fail bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reactionError = fail
}

func reactionJSON(r Reaction) map[string]any {
	return map[string]any{
		"reaction_id":   r.ID,
		"operator":      map[string]string{"operator_id": r.OperatorID, "operator_type": "app"},
		"reaction_type": map[string]string{"emoji_type": r.EmojiType},
	}
}

func (s *Server) serveReactions(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reactionError {
		writeJSON(w, http.StatusForbidden, map[string]any{"code": 231002, "msg": "reaction permission denied"})
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/open-apis/im/v1/messages/"), "/")
	if len(parts) < 2 || parts[1] != "reactions" {
		http.NotFound(w, r)
		return
	}
	messageID := parts[0]
	switch r.Method {
	case http.MethodGet:
		items := []map[string]any{}
		for _, reaction := range s.reactions {
			if reaction.MessageID == messageID {
				items = append(items, reactionJSON(reaction))
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"code": 0, "data": map[string]any{"items": items, "has_more": false}})
	case http.MethodPost:
		var body struct {
			ReactionType struct {
				EmojiType string `json:"emoji_type"`
			} `json:"reaction_type"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, reaction := range s.reactions {
			if reaction.MessageID == messageID && reaction.EmojiType == body.ReactionType.EmojiType && reaction.OperatorID == s.appID {
				writeJSON(w, http.StatusOK, map[string]any{"code": 0, "data": reactionJSON(reaction)})
				return
			}
		}
		s.reactionSeq++
		reaction := Reaction{ID: fmt.Sprintf("reaction_%d", s.reactionSeq), MessageID: messageID, EmojiType: body.ReactionType.EmojiType, OperatorID: s.appID}
		s.reactions = append(s.reactions, reaction)
		writeJSON(w, http.StatusOK, map[string]any{"code": 0, "data": reactionJSON(reaction)})
	case http.MethodDelete:
		if len(parts) != 3 {
			http.NotFound(w, r)
			return
		}
		for i, reaction := range s.reactions {
			if reaction.MessageID == messageID && reaction.ID == parts[2] {
				s.reactions = append(s.reactions[:i], s.reactions[i+1:]...)
				break
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"code": 0, "data": map[string]any{}})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}
