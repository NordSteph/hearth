package adapter

import (
	"errors"
	"sort"
	"sync"
)

// ErrUnknownAgent is returned by Registry.Get for unregistered agents.
var ErrUnknownAgent = errors.New("adapter: unknown agent")

// Registry is an in-memory registry of agents, keyed by Agent.ID().
type Registry struct {
	mu     sync.RWMutex
	agents map[string]Agent
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{agents: make(map[string]Agent)}
}

// Register adds or replaces an agent.
func (r *Registry) Register(a Agent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.agents == nil {
		r.agents = make(map[string]Agent)
	}
	r.agents[a.ID()] = a
}

// Get returns the agent registered under id, or ErrUnknownAgent.
func (r *Registry) Get(id string) (Agent, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.agents[id]
	if !ok {
		return nil, ErrUnknownAgent
	}
	return a, nil
}

// List returns all registered agents, sorted by ID.
func (r *Registry) List() []Agent {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Agent, 0, len(r.agents))
	for _, a := range r.agents {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID() < out[j].ID() })
	return out
}