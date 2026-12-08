// Passwordless sign-in (LM-052). The emailed link opens /auth/verify#token=...;
// the token is in the fragment, so it never reaches a server log. It is read
// once, removed from the address bar, and used only when the visitor presses
// the button, so a mail scanner that opens the link cannot use it up.
import { $, api, clearError, showError } from "./ui.js";

const SECTIONS = ["checking", "request", "confirm", "signed-in"];
const ROLES = { user: "User", operator: "Operator" };

function show(id) {
  for (const section of SECTIONS) $(section).hidden = section !== id;
}

function showSignedIn(user) {
  $("user-email").textContent = user.email || "";
  $("user-role").textContent = ROLES[user.role] || user.role || "";
  show("signed-in");
}

function showRequest(message) {
  $("sent").textContent = message || "";
  $("sent").hidden = !message;
  show("request");
}

async function loadSession() {
  try {
    showSignedIn(await api("/api/me"));
  } catch (error) {
    if (error.status !== 401) showError(error.message);
    showRequest();
  }
}

$("signin-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  clearError();
  const email = $("email").value.trim();
  if (!email) {
    showError("Enter your email address.");
    return;
  }
  $("send-link").disabled = true;
  try {
    const body = await api("/api/auth/login-requests", {
      method: "POST",
      body: JSON.stringify({ email }),
    });
    showRequest(body.message || "If this address can receive email, a sign-in link is on its way.");
  } catch (error) {
    showError(error.message);
  } finally {
    $("send-link").disabled = false;
  }
});

function confirmSignIn(token) {
  show("confirm");
  $("confirm-signin").addEventListener("click", async () => {
    clearError();
    $("confirm-signin").disabled = true;
    try {
      const body = await api("/api/auth/verify", {
        method: "POST",
        body: JSON.stringify({ token }),
      });
      showSignedIn(body.user);
    } catch (error) {
      showError(error.message);
      showRequest();
    } finally {
      $("confirm-signin").disabled = false;
    }
  });
}

$("signout").addEventListener("click", async () => {
  clearError();
  $("signout").disabled = true;
  try {
    await api("/api/auth/logout", { method: "POST" });
    showRequest("You are signed out.");
  } catch (error) {
    showError(error.message);
  } finally {
    $("signout").disabled = false;
  }
});

const token = new URLSearchParams(window.location.hash.slice(1)).get("token");
if (window.location.pathname !== "/signin" || window.location.hash) {
  history.replaceState(null, "", "/signin");
}
if (token) {
  confirmSignIn(token);
} else {
  loadSession();
}
