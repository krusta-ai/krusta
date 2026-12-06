import { useQueryClient } from "@tanstack/react-query";
import { useState, type SyntheticEvent } from "react";
import { getToken, setToken } from "../api/client";

/** Access token for servers that require one. Stored in this browser only. */
export function SettingsPage() {
  const queryClient = useQueryClient();
  const [value, setValue] = useState(() => getToken() ?? "");
  const [saved, setSaved] = useState(false);

  const save = (e: SyntheticEvent) => {
    e.preventDefault();
    setToken(value);
    setSaved(true);
    void queryClient.invalidateQueries();
  };

  return (
    <section className="page narrow">
      <header className="page-header">
        <h1>Settings</h1>
        <p className="muted">
          <code>krusta dev</code> opens the Studio with its token already set. Paste one here to use another server
          token. It is kept in this browser&apos;s local storage.
        </p>
      </header>
      <form onSubmit={save} className="form">
        <label htmlFor="token">Access token</label>
        <input
          id="token"
          type="password"
          autoComplete="off"
          value={value}
          onChange={(e) => {
            setValue(e.target.value);
            setSaved(false);
          }}
        />
        <div className="row">
          <button type="submit" className="button primary">
            Save
          </button>
          {saved && <span className="muted">Saved.</span>}
        </div>
      </form>
    </section>
  );
}
