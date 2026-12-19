package config

import (
	"reflect"
	"strings"

	json "github.com/bytedance/sonic"
)

// PreserveMissingSections restores, from src, every configuration field whose
// JSON key is absent from the submitted body. It is the merge step behind PATCH
// /api/config — and ONLY that verb: the handler decodes the body into a zero
// Config, so any section the caller omitted would otherwise become its zero
// value and the subsequent Save would erase it from disk (a partial update
// without "debrids" wiped every configured provider, api keys included).
//
// PUT /api/config deliberately does NOT call this: a full replacement means the
// omitted fields revert to their zero value, and softening that would make PUT
// indistinguishable from PATCH.
//
// The merge is RECURSIVE: it applies inside submitted sections too, not only at
// the top level. Submitting `{"repair":{"enabled":true}}` used to replace the
// WHOLE repair block, silently zeroing max_deletions_per_run (the
// destructive-action cap), stop_schedule, prune and regrab; now only "enabled"
// changes and the unmentioned knobs keep their stored values.
//
// Key presence is what separates "leave it alone" from "clear it": a key absent
// from body keeps the current value, while an explicitly submitted empty value
// (`"debrids": []`, `"download_folder": ""`, `"repair":{"prune":false}`) still
// overwrites. Bodies that carry every key (the web UI's full-config save) are
// unaffected because nothing is missing.
//
// Fields tagged `json:"-"` (e.g. Auth) are never copied here; the API handler
// manages those explicitly. Key matching prefers the exact JSON name and falls
// back to a case-insensitive match, mirroring the JSON decoder.
func (c *Config) PreserveMissingSections(src *Config, body []byte) error {
	if err := preserveMissingFields(reflect.ValueOf(c).Elem(), reflect.ValueOf(src).Elem(), body); err != nil {
		return err
	}
	return c.mergePostedDebridsByName(src, body)
}

// mergePostedDebridsByName fills, for each SUBMITTED provider, the keys its
// object left out from the live provider with the SAME NAME.
//
// 🔴 WHY. A posted array still replaces the stored one wholesale (see
// mergeMissingFields), and the web settings page posts the whole `debrids`
// list, but it has never collected every Debrid field: `workers`,
// `add_rate_limit` and `limit` are not on the form. Every UI save therefore
// silently deleted them from every provider, and, because Debrids is a cold
// section, restarted the process doing it. Measured: production carries
// `workers: 400` on both providers, and the owner saves from that page.
//
// Name is the identity here, never position: element-merging by index would
// graft one provider's api key onto another. The list semantics are kept:
//   - a provider omitted from the posted list is still removed;
//   - a posted provider with no live namesake (new, or renamed) is taken as
//     posted, with nothing inherited;
//   - a key the client DID send, including an explicit zero or empty value,
//     still overwrites.
//
// Only keys a client never mentioned are inherited, so a client that knows
// fewer fields than the server can no longer erase the ones it doesn't know.
func (c *Config) mergePostedDebridsByName(src *Config, body []byte) error {
	var posted map[string]any
	if err := json.Unmarshal(body, &posted); err != nil {
		return err
	}
	raw, ok := posted["debrids"]
	if !ok {
		for key, value := range posted {
			if strings.EqualFold(key, "debrids") {
				raw, ok = value, true
				break
			}
		}
	}
	list, isList := raw.([]any)
	if !ok || !isList || src == nil {
		return nil
	}

	live := make(map[string]int, len(src.Debrids))
	for i, d := range src.Debrids {
		if d.Name != "" {
			live[d.Name] = i
		}
	}
	for i := range c.Debrids {
		if i >= len(list) {
			break
		}
		object, isObject := list[i].(map[string]any)
		name := c.Debrids[i].Name
		j, found := live[name]
		if !isObject || name == "" || !found {
			continue
		}
		mergeMissingFields(reflect.ValueOf(&c.Debrids[i]).Elem(), reflect.ValueOf(src.Debrids[j]), object)
	}
	return nil
}

// PreserveMissingFields is the RepairConfig-level equivalent of
// PreserveMissingSections, and exists for the same reason: PATCH
// /api/repair/config decodes the submitted body into a zero RepairConfig, so
// without this merge every key the caller omitted would be silently reset —
// max_deletions_per_run to 0, stop_schedule to "" (stop schedule disabled),
// prune/regrab to false — which is not what a PARTIAL update promises.
//
// PUT /api/repair/config does not call this. There, clearing the omitted fields
// IS the contract, and it is safe because each knob's zero value is the
// conservative one (cap 0 ⇒ the default 100, prune/regrab false ⇒ delete
// nothing, repair nil ⇒ re-acquire).
//
// The Repair *bool tri-state is preserved exactly: an absent "repair" key keeps
// the current pointer (which may itself be nil, i.e. unset ⇒ defaults true),
// while an explicitly submitted true/false overwrites it.
func (r *RepairConfig) PreserveMissingFields(src RepairConfig, body []byte) error {
	return preserveMissingFields(reflect.ValueOf(r).Elem(), reflect.ValueOf(src), body)
}

// preserveMissingFields copies onto dst, from src, every field whose JSON key
// is absent from the posted body. dst must be a settable struct value and src a
// struct value of the same type.
func preserveMissingFields(dst, from reflect.Value, body []byte) error {
	var posted map[string]any
	if err := json.Unmarshal(body, &posted); err != nil {
		return err
	}
	mergeMissingFields(dst, from, posted)
	return nil
}

// mergeMissingFields walks dst/from in lockstep against the decoded body.
//
// Key presence — not the decoded value — separates "leave it alone" from "clear
// it", so an explicitly posted zero value still overwrites and a *bool that was
// never mentioned keeps its current pointer (nil included). Fields tagged
// `json:"-"` are never copied.
//
// Value kinds are treated as follows:
//
//   - struct (and pointer-to-struct): recursed into, so a partially posted
//     section keeps the fields it did not mention. This is what protects
//     repair.max_deletions_per_run from a `{"repair":{"enabled":true}}` PATCH.
//   - slice/array (debrids, arrs, usenet.providers, repair.arrs, …): NOT
//     element-merged. A posted array is the caller's complete list and REPLACES
//     the stored one wholesale (index is not identity — element-merging would
//     graft one provider's api key onto another). An absent array is preserved.
//   - map (custom_folders, …): NOT key-merged, for the same reason. A posted
//     object replaces wholesale; an absent one is preserved. Note this is the
//     one place a JSON object does not recurse — the distinction is the Go
//     type, not the JSON shape.
//   - everything else (scalars, *bool): the decoded value stands.
//
// A posted `null` for a struct field is "explicitly present" and therefore
// clears that section, exactly as before this became recursive.
func mergeMissingFields(dst, from reflect.Value, posted map[string]any) {
	folded := make(map[string]any, len(posted))
	for key, value := range posted {
		folded[strings.ToLower(key)] = value
	}

	for i, t := 0, dst.Type(); i < t.NumField(); i++ {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = field.Name
		}

		value, ok := posted[name]
		if !ok {
			value, ok = folded[strings.ToLower(name)]
		}
		// A renamed field carries its previous JSON key in an `alias` tag. A
		// caller using the old name IS speaking about this field, so the alias
		// counts as mentioned — otherwise a PATCH sending only the deprecated key
		// would be silently overwritten from the live config, the exact opposite
		// of what the caller asked for. The struct's UnmarshalJSON is what puts
		// the aliased VALUE onto the current field; this settles only presence.
		if !ok {
			if alias := field.Tag.Get("alias"); alias != "" {
				_, ok = posted[alias]
				if !ok {
					_, ok = folded[strings.ToLower(alias)]
				}
			}
		}
		if !ok {
			// Never mentioned: keep what is currently configured.
			dst.Field(i).Set(from.Field(i))
			continue
		}

		// The key IS present, so the caller spoke about this field and the
		// decoded value stands — except for nested structs, which are merged
		// field by field so the keys the caller left out of the object are
		// preserved too.
		nested, isObject := value.(map[string]any)
		if !isObject {
			continue
		}
		if d, f, mergeable := structPair(dst.Field(i), from.Field(i)); mergeable {
			mergeMissingFields(d, f, nested)
		}
	}
}

// structPair resolves a dst/from field pair to the struct values the recursion
// needs, following one level of pointer indirection. It reports false for
// anything that is not a struct of the same type on both sides (maps included —
// see mergeMissingFields), and for a pointer that is nil on either side, where
// there is either nothing to merge into or nothing left to preserve.
func structPair(dst, from reflect.Value) (reflect.Value, reflect.Value, bool) {
	if dst.Kind() == reflect.Pointer {
		if dst.IsNil() || from.Kind() != reflect.Pointer || from.IsNil() {
			return reflect.Value{}, reflect.Value{}, false
		}
		dst, from = dst.Elem(), from.Elem()
	}
	if dst.Kind() != reflect.Struct || from.Kind() != reflect.Struct || dst.Type() != from.Type() {
		return reflect.Value{}, reflect.Value{}, false
	}
	return dst, from, true
}
