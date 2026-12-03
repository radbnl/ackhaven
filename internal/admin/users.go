package admin

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"golang.org/x/crypto/bcrypt"
	"relay/internal/store"
)

var errPasswordLength = errors.New("password must be 12 to 72 bytes")

func hashUserPassword(password string) (string, error) {
	if len(password) < 12 || len(password) > 72 {
		return "", errPasswordLength
	}
	b, err := bcrypt.GenerateFromPassword([]byte(password), 12)
	return string(b), err
}

type usersView struct {
	Users    []store.User
	Username string
	Role     string
}

// Users pages go through the shared session, role and POST CSRF checks.
func (s *Server) usersPage(w http.ResponseWriter, r *http.Request, sess *session) {
	s.showUsers(w, r, sess, http.StatusOK, "", usersView{})
}

func (s *Server) showUsers(w http.ResponseWriter, r *http.Request, sess *session, status int, problem string, v usersView) {
	all, err := s.o.Store.ListUsers(r.Context())
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	v.Users = all
	var flash string
	switch r.URL.Query().Get("done") {
	case "created":
		flash = "Account created."
	case "role":
		flash = "Role saved."
	case "password":
		flash = "Password reset. Existing sessions have ended."
	case "status":
		flash = "Account status saved."
	}
	s.render(w, status, "users", page{Title: "Users", Nav: "users", CSRF: sess.csrf, Error: problem, Flash: flash, Data: v})
}

func (s *Server) finishUserUpdate(w http.ResponseWriter, r *http.Request, sess *session, err error, result string, v usersView) {
	var problem string
	switch {
	case err == nil:
		http.Redirect(w, r, "/users?done="+result, http.StatusSeeOther)
		return
	case errors.Is(err, errPasswordLength):
		problem = "Choose a password between 12 and 72 bytes."
	case errors.Is(err, store.ErrLastAdmin):
		problem = "At least one enabled administrator is required. Enable another administrator first."
	case errors.Is(err, store.ErrInvalidUser):
		problem = "Check the username and role and try again."
	case errors.Is(err, store.ErrUserTaken):
		problem = "That username is already in use."
	case errors.Is(err, store.ErrNotFound):
		s.message(w, sess, http.StatusNotFound, "That account no longer exists.")
		return
	default:
		s.fail(w, sess, err)
		return
	}
	s.showUsers(w, r, sess, http.StatusUnprocessableEntity, problem, v)
}

func (s *Server) createUser(w http.ResponseWriter, r *http.Request, sess *session) {
	v := usersView{Username: strings.TrimSpace(r.PostFormValue("username")), Role: r.PostFormValue("role")}
	hash, err := hashUserPassword(r.PostFormValue("password"))
	if err == nil {
		err = s.o.Store.CreateUser(r.Context(), v.Username, hash, v.Role, s.audit(r, "account created", "", "username="+v.Username+" role="+v.Role))
	}
	s.finishUserUpdate(w, r, sess, err, "created", v)
}

func (s *Server) changeUserRole(w http.ResponseWriter, r *http.Request, sess *session) {
	id := pathID(r)
	role := r.PostFormValue("role")
	err := s.o.Store.SetUserRole(r.Context(), id, role, s.audit(r, "account role changed", "", fmt.Sprintf("user ID %d role=%s", id, role)))
	s.finishUserUpdate(w, r, sess, err, "role", usersView{})
}

func (s *Server) resetUserPassword(w http.ResponseWriter, r *http.Request, sess *session) {
	id := pathID(r)
	hash, err := hashUserPassword(r.PostFormValue("password"))
	if err == nil {
		err = s.o.Store.ResetUserPassword(r.Context(), id, hash, s.audit(r, "account password reset", "", fmt.Sprintf("user ID %d", id)))
	}
	s.finishUserUpdate(w, r, sess, err, "password", usersView{})
}

func (s *Server) changeUserStatus(w http.ResponseWriter, r *http.Request, sess *session) {
	id := pathID(r)
	state := r.PostFormValue("enabled")
	if state != "true" && state != "false" {
		s.message(w, sess, http.StatusBadRequest, "Choose an account status.")
		return
	}
	enabled := state == "true"
	action := "account disabled"
	if enabled {
		action = "account enabled"
	}
	err := s.o.Store.SetUserEnabled(r.Context(), id, enabled, s.audit(r, action, "", fmt.Sprintf("user ID %d", id)))
	s.finishUserUpdate(w, r, sess, err, "status", usersView{})
}
