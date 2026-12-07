import { useQueryClient } from "@tanstack/react-query";
import { useState, type SyntheticEvent } from "react";
import { getServer, getToken, setServer, setToken, studioConfig } from "@/api/client";
import { Button } from "@/components/ui/button";
import { Input, Select } from "@/components/ui/input";
import { tokenKey } from "@/lib/servers";

/**
 * Picks the server (when the Studio offers more than one) and its access token. Saving
 * stores both in this browser and reloads every query from the chosen server.
 */
export function ServerForm({ submitLabel }: { submitLabel: string }) {
  const queryClient = useQueryClient();
  const [server, setServerValue] = useState(getServer);
  const [token, setTokenValue] = useState(() => getToken() ?? "");
  const [saved, setSaved] = useState(false);

  const save = (e: SyntheticEvent) => {
    e.preventDefault();
    setServer(server);
    setToken(token);
    setSaved(true);
    // Drop the old server's data instead of showing it under the new one.
    void queryClient.resetQueries();
  };

  return (
    <form onSubmit={save} className="flex flex-col gap-2">
      {studioConfig.apiUrls.length > 1 && (
        <>
          <label htmlFor="server" className="font-medium">
            Server
          </label>
          <Select
            id="server"
            value={server}
            onChange={(e) => {
              setServerValue(e.target.value);
              // Show the token stored for that server, not the previous one's.
              setTokenValue(window.localStorage.getItem(tokenKey(e.target.value)) ?? "");
              setSaved(false);
            }}
          >
            {studioConfig.apiUrls.map((url) => (
              <option key={url} value={url}>
                {url}
              </option>
            ))}
          </Select>
        </>
      )}
      <label htmlFor="token" className="font-medium">
        Access token
      </label>
      <p className="text-subtle">
        If the server requires an access token, paste it here or open the Studio with{" "}
        <code className="font-mono">?token=…</code> in the URL. It is kept in this browser&apos;s local storage, one per
        server.
      </p>
      <Input
        id="token"
        type="password"
        autoComplete="off"
        value={token}
        onChange={(e) => {
          setTokenValue(e.target.value);
          setSaved(false);
        }}
      />
      <div className="mt-1 flex items-center gap-2">
        <Button type="submit" variant="primary">
          {submitLabel}
        </Button>
        {saved && <span className="text-subtle">Saved.</span>}
      </div>
    </form>
  );
}
