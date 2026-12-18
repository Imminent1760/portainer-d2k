package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/portainer/d2k/internal/pki"
	"github.com/portainer/d2k/internal/types"
)

const (
	TLSSecretName       = "d2k-tls"
	ClientTLSSecretName = "d2k-client"
	tlsBootstrapName    = "d2k-tls-bootstrap"
)

type TLSMaterial struct {
	Cert, Key, CA []byte
}

const (
	annotationGeneratedTLS  = types.LabelPrefix + "/generated"
	annotationClientPending = types.LabelPrefix + "/client-pending"
	annotationTLSGeneration = types.LabelPrefix + "/tls-generation"
	annotationTLSTargetUID  = types.LabelPrefix + "/tls-target-uid"
	annotationTLSRetired    = types.LabelPrefix + "/tls-retired"
)

func tlsGeneration(ca []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(ca))
}

// EnsureTLS uses a single CAS-protected bootstrap Secret as the durable source
// of a generated certificate pair. All competing starts use the same pair.
// No CA private key is stored. A pending server is never returned to serve.
func (a *KubernetesDockerAdapter) EnsureTLS(ctx context.Context, sans []string) (TLSMaterial, bool, error) {
	secrets := a.client.CoreV1().Secrets(a.namespace)
	for attempt := 0; attempt < 12; attempt++ {
		server, err := secrets.Get(ctx, TLSSecretName, metav1GetOptions())
		if errors.IsNotFound(err) {
			server = nil
		} else if err != nil {
			return TLSMaterial{}, false, err
		}
		if server != nil && (server.Annotations[annotationGeneratedTLS] != "true" || server.Annotations[annotationClientPending] != "true") {
			if server.Annotations[annotationGeneratedTLS] == "true" {
				if err := retireTLSBootstrap(ctx, secrets, server); err != nil {
					return TLSMaterial{}, false, err
				}
			}
			return tlsMaterial(server), false, nil
		}

		client, err := secrets.Get(ctx, ClientTLSSecretName, metav1GetOptions())
		if errors.IsNotFound(err) {
			client = nil
		} else if err != nil {
			return TLSMaterial{}, false, err
		}
		// Recover a legacy or current crash after client publication but before
		// the pending flag was cleared without replacing a usable CA.
		if server != nil && client != nil && tlsClientMatches(server, client) {
			next := server.DeepCopy()
			delete(next.Annotations, annotationClientPending)
			stored, err := secrets.Update(ctx, next, metav1.UpdateOptions{})
			if errors.IsConflict(err) {
				continue
			}
			if err != nil {
				return TLSMaterial{}, false, err
			}
			if err := retireTLSBootstrap(ctx, secrets, stored); err != nil {
				return TLSMaterial{}, false, err
			}
			return tlsMaterial(stored), true, nil
		}
		if client != nil {
			// A concurrent writer can publish the client after our server
			// read. Retry a changed server observation, not a mismatched pair.
			current, readErr := secrets.Get(ctx, TLSSecretName, metav1GetOptions())
			if readErr == nil && (server == nil || current.UID != server.UID || current.ResourceVersion != server.ResourceVersion || current.Annotations[annotationClientPending] != server.Annotations[annotationClientPending]) {
				continue
			}
			if readErr != nil && !errors.IsNotFound(readErr) {
				return TLSMaterial{}, false, readErr
			}
			// Never overwrite a foreign or mismatched client Secret.
			return TLSMaterial{}, false, fmt.Errorf("existing %s does not match the pending server; review both Secrets before recovery", ClientTLSSecretName)
		}

		stage, err := a.tlsBootstrap(ctx, secrets, server, sans)
		if errors.IsAlreadyExists(err) || errors.IsConflict(err) {
			continue
		}
		if err != nil {
			return TLSMaterial{}, false, err
		}
		generation := stage.Annotations[annotationTLSGeneration]
		if server == nil || server.Annotations[annotationTLSGeneration] == "" {
			data := map[string][]byte{
				"tls.crt": stage.Data["server.crt"], "tls.key": stage.Data["server.key"], "ca.crt": stage.Data["ca.crt"],
			}
			next := tlsSecret(TLSSecretName, data)
			if server != nil {
				next = server.DeepCopy()
				next.Data = data
			}
			if next.Annotations == nil {
				next.Annotations = map[string]string{}
			}
			next.Annotations[annotationGeneratedTLS] = "true"
			next.Annotations[annotationClientPending] = "true"
			next.Annotations[annotationTLSGeneration] = generation
			if server == nil {
				_, err = secrets.Create(ctx, next, metav1.CreateOptions{})
			} else {
				_, err = secrets.Update(ctx, next, metav1.UpdateOptions{})
			}
			if errors.IsAlreadyExists(err) || errors.IsConflict(err) {
				continue
			}
			if err != nil {
				return TLSMaterial{}, false, err
			}
			// Re-read the accepted server UID and version before publication.
			continue
		}
		if server.Annotations[annotationTLSGeneration] != generation || !bytes.Equal(server.Data["ca.crt"], stage.Data["ca.crt"]) || !bytes.Equal(server.Data["tls.crt"], stage.Data["server.crt"]) || !bytes.Equal(server.Data["tls.key"], stage.Data["server.key"]) {
			return TLSMaterial{}, false, fmt.Errorf("pending server does not match its bootstrap generation")
		}
		current, err := secrets.Get(ctx, TLSSecretName, metav1GetOptions())
		if err != nil {
			return TLSMaterial{}, false, err
		}
		if current.UID != server.UID || current.ResourceVersion != server.ResourceVersion {
			continue
		}
		next := tlsSecret(ClientTLSSecretName, map[string][]byte{
			"ca.pem": stage.Data["ca.crt"], "cert.pem": stage.Data["client.crt"], "key.pem": stage.Data["client.key"],
		})
		next.Annotations = map[string]string{annotationGeneratedTLS: "true", annotationTLSGeneration: generation}
		next.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Secret", Name: server.Name, UID: server.UID}}
		if _, err := secrets.Create(ctx, next, metav1.CreateOptions{}); err != nil && !errors.IsAlreadyExists(err) {
			return TLSMaterial{}, false, err
		}
		// The next iteration validates the stored client before committing.
	}
	return TLSMaterial{}, false, fmt.Errorf("TLS bootstrap did not converge after concurrent changes")
}

// RecoverMountedTLS checks generated pending state even when the projected
// server files already exist. A manual Secret or a missing Secret is never
// generated by this method.
func (a *KubernetesDockerAdapter) RecoverMountedTLS(ctx context.Context, sans []string) (TLSMaterial, bool, error) {
	server, err := a.client.CoreV1().Secrets(a.namespace).Get(ctx, TLSSecretName, metav1GetOptions())
	if errors.IsNotFound(err) {
		return TLSMaterial{}, false, nil
	}
	if err != nil {
		return TLSMaterial{}, false, err
	}
	if server.Annotations[annotationGeneratedTLS] != "true" {
		return TLSMaterial{}, false, nil
	}
	pending := server.Annotations[annotationClientPending] == "true"
	material, changed, err := a.EnsureTLS(ctx, sans)
	return material, pending || changed, err
}

func (a *KubernetesDockerAdapter) tlsBootstrap(ctx context.Context, secrets v1.SecretInterface, server *corev1.Secret, sans []string) (*corev1.Secret, error) {
	stage, err := secrets.Get(ctx, tlsBootstrapName, metav1GetOptions())
	if err == nil {
		if stage.Annotations[annotationGeneratedTLS] == "true" && stage.Annotations[annotationTLSRetired] == "true" {
			// Keep the scrubbed reservation until an explicit, quiesced
			// rotation. A stale initializer must not recreate staging keys
			// after the successful initializer has finished.
			current, readErr := secrets.Get(ctx, TLSSecretName, metav1GetOptions())
			if readErr == nil && (server == nil || current.UID != server.UID || current.ResourceVersion != server.ResourceVersion || current.Annotations[annotationClientPending] != server.Annotations[annotationClientPending]) {
				return nil, errors.NewConflict(corev1.Resource("secrets"), tlsBootstrapName, fmt.Errorf("server changed during bootstrap"))
			}
			if readErr != nil && !errors.IsNotFound(readErr) {
				return nil, readErr
			}
			return nil, fmt.Errorf("TLS bootstrap was retired; stop all d2k instances and review the server, client and bootstrap Secrets before rotation")
		}
		if stage.Annotations[annotationGeneratedTLS] != "true" || stage.Annotations[annotationTLSGeneration] != tlsGeneration(stage.Data["ca.crt"]) {
			return nil, fmt.Errorf("foreign or invalid TLS bootstrap Secret")
		}
		target := stage.Annotations[annotationTLSTargetUID]
		if (server == nil && target != "") || (server != nil && server.Annotations[annotationTLSGeneration] != stage.Annotations[annotationTLSGeneration] && target != string(server.UID)) {
			return nil, fmt.Errorf("TLS bootstrap target identity changed; review pending state")
		}
		if _, err := tls.X509KeyPair(stage.Data["server.crt"], stage.Data["server.key"]); err != nil {
			return nil, fmt.Errorf("invalid staged server key pair: %w", err)
		}
		if !validTLSClient(stage.Data["ca.crt"], stage.Data["client.crt"], stage.Data["client.key"]) {
			return nil, fmt.Errorf("invalid staged client key pair")
		}
		return stage, nil
	}
	if !errors.IsNotFound(err) {
		return nil, err
	}
	// If the server names an already-staged generation, absence of that
	// stage is corruption, not permission to generate a different CA.
	if server != nil && server.Annotations[annotationTLSGeneration] != "" {
		return nil, fmt.Errorf("pending TLS generation has lost its bootstrap Secret")
	}

	names := slices.Clone(sans)
	for _, n := range []string{"d2k", "d2k." + a.namespace, "d2k." + a.namespace + ".svc", "d2k." + a.namespace + ".svc.cluster.local", "localhost", "127.0.0.1"} {
		if !slices.Contains(names, n) {
			names = append(names, n)
		}
	}
	files, err := pki.Generate(names)
	if err != nil {
		return nil, err
	}
	stage = tlsSecret(tlsBootstrapName, map[string][]byte{
		"server.crt": files["server/tls.crt"], "server.key": files["server/tls.key"], "ca.crt": files["server/ca.crt"],
		"client.crt": files["client/cert.pem"], "client.key": files["client/key.pem"],
	})
	stage.Annotations = map[string]string{annotationGeneratedTLS: "true", annotationTLSGeneration: tlsGeneration(stage.Data["ca.crt"])}
	if server != nil {
		stage.Annotations[annotationTLSTargetUID] = string(server.UID)
	}
	return secrets.Create(ctx, stage, metav1.CreateOptions{})
}

func validTLSClient(ca, cert, key []byte) bool {
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil || len(pair.Certificate) == 0 {
		return false
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return false
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return false
	}
	_, err = leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	return err == nil
}

func tlsClientMatches(server, client *corev1.Secret) bool {
	if !bytes.Equal(server.Data["ca.crt"], client.Data["ca.pem"]) {
		return false
	}
	return validTLSClient(server.Data["ca.crt"], client.Data["cert.pem"], client.Data["key.pem"])
}

func retireTLSBootstrap(ctx context.Context, secrets v1.SecretInterface, server *corev1.Secret) error {
	for attempt := 0; attempt < 12; attempt++ {
		stage, err := secrets.Get(ctx, tlsBootstrapName, metav1GetOptions())
		if errors.IsNotFound(err) {
			return nil // existing installations without a reservation
		}
		if err != nil {
			return err
		}
		if stage.Annotations[annotationGeneratedTLS] != "true" || stage.Annotations[annotationTLSGeneration] != tlsGeneration(server.Data["ca.crt"]) {
			return nil // foreign or unrelated generation
		}
		if stage.Annotations[annotationTLSRetired] == "true" && len(stage.Data) == 0 {
			return nil
		}
		if !bytes.Equal(stage.Data["ca.crt"], server.Data["ca.crt"]) {
			return fmt.Errorf("TLS bootstrap does not match the committed server")
		}
		next := stage.DeepCopy()
		next.Data = nil
		next.Annotations[annotationTLSRetired] = "true"
		next.Annotations[annotationTLSTargetUID] = string(server.UID)
		if _, err := secrets.Update(ctx, next, metav1.UpdateOptions{}); errors.IsConflict(err) {
			continue
		} else {
			return err
		}
	}
	return fmt.Errorf("TLS bootstrap retirement did not converge")
}

func tlsSecret(name string, data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app": "d2k"}},
		Data:       data,
	}
}

func tlsMaterial(s *corev1.Secret) TLSMaterial {
	return TLSMaterial{Cert: s.Data["tls.crt"], Key: s.Data["tls.key"], CA: s.Data["ca.crt"]}
}
