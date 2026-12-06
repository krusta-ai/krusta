import { useQueryClient } from "@tanstack/react-query";
import { useState, type SyntheticEvent } from "react";
import { getToken, setToken } from "@/api/client";
import { PageBody, PageTitle, TopBar } from "@/components/page";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import { Input } from "@/components/ui/input";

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
    <>
      <TopBar crumbs={<span>Settings</span>} />
      <PageBody className="max-w-xl">
        <PageTitle title="Settings" />
        <Card className="p-4">
          <form onSubmit={save} className="flex flex-col gap-2">
            <label htmlFor="token" className="font-medium">
              Access token
            </label>
            <p className="text-subtle">
              If the server requires an access token, paste it here or open the Studio with{" "}
              <code className="font-mono">?token=…</code> in the URL. It is kept in this browser&apos;s local storage.
            </p>
            <Input
              id="token"
              type="password"
              autoComplete="off"
              value={value}
              onChange={(e) => {
                setValue(e.target.value);
                setSaved(false);
              }}
            />
            <div className="mt-1 flex items-center gap-2">
              <Button type="submit" variant="primary">
                Save
              </Button>
              {saved && <span className="text-subtle">Saved.</span>}
            </div>
          </form>
        </Card>
      </PageBody>
    </>
  );
}
