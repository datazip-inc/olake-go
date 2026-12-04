package testutils

import (
	"encoding/json"
	"fmt"
	"strings"
)

// The catalog files in a suite's working directory
const (
	AvailableStreamsFile = "available_streams.json"
	SelectedStreamsFile  = "selected_streams.json"
	// StreamsFile is the streams v1 catalog
	StreamsFile = "streams.json"
)

// CatalogFiles is one catalog in a suite's working directory: the available_streams.json +
// selected_streams.json pair, or streams.json under streams v1. Either way the harness reads and
// edits it as a single {"streams": [...], "selected_streams": {...}} document, the shape both
// formats share.
type CatalogFiles struct {
	streamsV1 bool
	streams   string
	available string
	selected  string
}

// Catalog is the working catalog discover writes and sync reads.
func (c *TestConfig) Catalog() CatalogFiles {
	return c.catalogNamed("")
}

// catalogNamed is the catalog whose files carry prefix ahead of their usual names.
func (c *TestConfig) catalogNamed(prefix string) CatalogFiles {
	return CatalogFiles{
		streamsV1: c.StreamsV1,
		streams:   c.GetFilePath(prefix + StreamsFile),
		available: c.GetFilePath(prefix + AvailableStreamsFile),
		selected:  c.GetFilePath(prefix + SelectedStreamsFile),
	}
}

// RenderCatalog renders the committed catalog templates into the catalog whose files carry prefix
// ahead of their usual names, an empty prefix being the working catalog, and returns it.
func (c *TestConfig) RenderCatalog(prefix string) (CatalogFiles, error) {
	files := []string{AvailableStreamsFile, SelectedStreamsFile}
	if c.StreamsV1 {
		files = []string{StreamsFile}
	}
	for _, file := range files {
		if err := c.RenderConfig(catalogTemplate(file), prefix+file); err != nil {
			return CatalogFiles{}, err
		}
	}
	return c.catalogNamed(prefix), nil
}

// catalogTemplate names the committed template a catalog file renders from.
func catalogTemplate(file string) string {
	return strings.TrimSuffix(file, ".json") + ".template.json"
}

// CatalogArgs points olake at the config's working catalog.
func (c *TestConfig) CatalogArgs() []string {
	if c.StreamsV1 {
		return []string{"--catalog", ContainerPath(StreamsFile)}
	}
	return []string{"--available-streams", ContainerPath(AvailableStreamsFile), "--selected-streams", ContainerPath(SelectedStreamsFile)}
}

func (f CatalogFiles) String() string {
	if f.streamsV1 {
		return f.streams
	}
	return fmt.Sprintf("%s + %s", f.available, f.selected)
}

// Read loads the catalog as a single {"streams", "selected_streams"} document.
func (f CatalogFiles) Read() (map[string]interface{}, error) {
	if f.streamsV1 {
		return readJSONDoc(f.streams)
	}
	available, err := readJSONDoc(f.available)
	if err != nil {
		return nil, err
	}
	selected, err := readJSONDoc(f.selected)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"streams":          available["streams"],
		"selected_streams": selected["selected_streams"],
	}, nil
}

// Write stores a {"streams", "selected_streams"} document as the catalog.
func (f CatalogFiles) Write(doc map[string]interface{}) error {
	if f.streamsV1 {
		return writeJSONDoc(f.streams, doc)
	}
	if err := writeJSONDoc(f.available, map[string]interface{}{"streams": doc["streams"]}); err != nil {
		return err
	}
	return writeJSONDoc(f.selected, map[string]interface{}{"selected_streams": doc["selected_streams"]})
}

// Edit reads the catalog, applies edit to it, and writes it back.
func (f CatalogFiles) Edit(edit func(doc map[string]interface{}) error) error {
	doc, err := f.Read()
	if err != nil {
		return err
	}
	if err := edit(doc); err != nil {
		return err
	}
	return f.Write(doc)
}

// AvailableStreamEntry returns the "stream" object of the streams[] entry for namespace.name, nil when absent.
func AvailableStreamEntry(doc map[string]interface{}, namespace, name string) map[string]interface{} {
	entries, _ := doc["streams"].([]interface{})
	for _, raw := range entries {
		wrapper, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		stream, ok := wrapper["stream"].(map[string]interface{})
		if ok && stream["namespace"] == namespace && stream["name"] == name {
			return stream
		}
	}
	return nil
}

// SelectedStreamEntry returns the selected_streams entry for namespace.name, nil when absent.
func SelectedStreamEntry(doc map[string]interface{}, namespace, name string) map[string]interface{} {
	selected, _ := doc["selected_streams"].(map[string]interface{})
	entries, _ := selected[namespace].([]interface{})
	for _, raw := range entries {
		entry, ok := raw.(map[string]interface{})
		if ok && fmt.Sprint(entry["stream_name"]) == name {
			return entry
		}
	}
	return nil
}

// CloneStream adds to doc a stream named to that is a copy of the stream named from in namespace:
// its streams[] entry and its selected_streams entry. Only the name fields change (name,
// destination_table, stream_name), so the clone has the schema of the original, which is what a
// source table of the same shape discovers as. A name field keeps the letter case of the original,
// because Oracle and DB2 spell their streams in upper case. A from missing from streams[] is an
// error. If from has no selected_streams entry, the clone is added unselected; callers that need
// it selected must select it themselves.
func CloneStream(doc map[string]interface{}, namespace, from, to string) error {
	rename := func(value interface{}) interface{} {
		current, _ := value.(string)
		if strings.EqualFold(current, from) {
			return Ternary(current == strings.ToUpper(current), strings.ToUpper(to), to)
		}
		return value
	}
	entries, _ := doc["streams"].([]interface{})
	var cloned bool
	for _, raw := range entries {
		wrapper, _ := raw.(map[string]interface{})
		stream, _ := wrapper["stream"].(map[string]interface{})
		if stream == nil || stream["namespace"] != namespace || !strings.EqualFold(fmt.Sprint(stream["name"]), from) {
			continue
		}
		copied, err := deepCopyJSON(wrapper)
		if err != nil {
			return err
		}
		copiedStream := copied["stream"].(map[string]interface{})
		copiedStream["name"] = rename(copiedStream["name"])
		if _, ok := copiedStream["destination_table"]; ok {
			copiedStream["destination_table"] = rename(copiedStream["destination_table"])
		}
		doc["streams"] = append(entries, copied)
		cloned = true
		break
	}
	if !cloned {
		return fmt.Errorf("stream %s.%s not found in the catalog to clone as %s", namespace, from, to)
	}
	selected, _ := doc["selected_streams"].(map[string]interface{})
	selectedEntries, _ := selected[namespace].([]interface{})
	for _, raw := range selectedEntries {
		entry, _ := raw.(map[string]interface{})
		if entry == nil || !strings.EqualFold(fmt.Sprint(entry["stream_name"]), from) {
			continue
		}
		copied, err := deepCopyJSON(entry)
		if err != nil {
			return err
		}
		copied["stream_name"] = rename(copied["stream_name"])
		selected[namespace] = append(selectedEntries, copied)
		break
	}
	return nil
}

func deepCopyJSON(in map[string]interface{}) (map[string]interface{}, error) {
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, fmt.Errorf("failed to copy a catalog entry: %w", err)
	}
	return ParseJSONDoc(raw)
}
