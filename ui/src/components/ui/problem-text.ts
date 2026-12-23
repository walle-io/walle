import { ApiProblem } from "../../api/client";

/** The text of a failed request: the problem's detail when it has one. */
export function problemText(error: unknown): string {
  if (error instanceof ApiProblem) {
    return error.detail ?? error.title;
  }
  return error instanceof Error ? error.message : "Request failed";
}
