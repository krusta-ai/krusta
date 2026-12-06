import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { ApiError, captureTokenFromUrl } from "./api/client";
import { router } from "./router";
import "./styles.css";

captureTokenFromUrl();

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      // Auth and missing-resource errors will not fix themselves on retry.
      retry: (count, error) =>
        count < 2 && !(error instanceof ApiError && [401, 404].includes(error.status)),
      refetchOnWindowFocus: false,
    },
  },
});

const root = document.getElementById("root");
if (root) {
  createRoot(root).render(
    <StrictMode>
      <QueryClientProvider client={queryClient}>
        <RouterProvider router={router} />
      </QueryClientProvider>
    </StrictMode>,
  );
}
