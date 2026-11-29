import { createLazyRoute } from "@tanstack/react-router";
import { SignInPage } from "../../pages/auth/sign-in-page";

export const Route = createLazyRoute("/sign-in")({ component: SignInPage });
