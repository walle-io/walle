import { useLocation, useNavigate } from "@tanstack/react-router";
import { CircleAlert, LockKeyhole, RotateCw } from "lucide-react";
import { useEffect, useState } from "react";
import { ApiProblem } from "../api/client";
import { Button } from "../components/ui/button";

function describe(error: unknown): {
  title: string;
  detail?: string;
  requestId?: string;
} {
  if (error instanceof ApiProblem) {
    if (error.status === 403) {
      return {
        title: "Not allowed",
        detail:
          error.detail ??
          "Your role does not allow this. Ask a walle admin for access.",
        requestId: error.requestId,
      };
    }
    return {
      title: error.title,
      detail: error.detail,
      requestId: error.requestId,
    };
  }
  return {
    title: "Something went wrong",
    detail: error instanceof Error ? error.message : undefined,
  };
}

/**
 * Shows a failed load: the problem title, its detail and the request id to quote to whoever
 * runs walle. A `401` instead goes to sign-in, carrying where the user was.
 */
export function ErrorView({
  error,
  reset,
}: {
  error: unknown;
  reset?: () => void;
}) {
  const navigate = useNavigate();
  const href = useLocation({ select: (l) => l.href });
  // Where the user was when the 401 came; the location changes once the navigation starts.
  const [returnTo] = useState(href);
  const unauthenticated = error instanceof ApiProblem && error.status === 401;

  useEffect(() => {
    if (unauthenticated && !returnTo.startsWith("/sign-in")) {
      navigate({
        to: "/sign-in",
        search: { return_to: returnTo },
        replace: true,
      });
    }
  }, [unauthenticated, navigate, returnTo]);

  if (unauthenticated) {
    return (
      <output className="text-muted block p-6">Taking you to sign-in…</output>
    );
  }

  const { title, detail, requestId } = describe(error);
  const Icon =
    error instanceof ApiProblem && error.status === 403
      ? LockKeyhole
      : CircleAlert;
  return (
    <div className="flex max-w-xl flex-col items-start gap-3 py-2" role="alert">
      <Icon aria-hidden="true" className="text-failing size-5" />
      <h1 className="text-xl font-semibold">{title}</h1>
      {detail ? <p className="text-muted">{detail}</p> : null}
      {requestId ? (
        <p className="text-muted text-sm">
          Request ID{" "}
          <code className="bg-sunken text-ink rounded-sm px-1 py-0.5">
            {requestId}
          </code>
        </p>
      ) : null}
      {reset ? (
        <Button className="mt-1" onClick={reset}>
          <RotateCw aria-hidden="true" className="size-4" />
          Try again
        </Button>
      ) : null}
    </div>
  );
}
